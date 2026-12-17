package testkit

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	yamlv3 "go.yaml.in/yaml/v3"

	"github.com/vislake/speed/pkg/observability"
)

// Tier selects which test layer a Harness runs.
type Tier int

const (
	// TierL1 drives train in process without HTTP.
	TierL1 Tier = iota + 1
	// TierL2 drives train through the speed HTTP and MCP modules in process.
	TierL2
	// TierL3 drives a real merge-train serve process.
	TierL3
)

// Option configures a Harness.
type Option func(*config)

type configStep struct {
	file        string
	hasFile     bool
	key         string
	value       any
	hasOverride bool
}

type config struct {
	tier          Tier
	repoFixture   string
	clockStart    time.Time
	githubToken   string
	meterProvider observability.MeterProvider
	binary        string
	timeout       time.Duration
	steps         []configStep
}

const (
	// HangTimeout only ends a test that has hung; it is not a bound on how
	// quickly an operation must return.
	HangTimeout            = 2 * time.Minute
	defaultHarnessTimeout = HangTimeout
	defaultGitHubToken    = "testkit-github-token"
)

var defaultClockStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

const projectConfigTemplate = `host:
  backup-keep: 5
  daemon: none
  mcp-client-name: merge-train
log:
  level: info
  outputs:
    - to: file
      format: json
      path: .merge-train/logs/daemon.log
      max-size-mb: 100
      max-files: 10
      max-age-days: 30
http:
  listeners:
    loopback:
      address: 127.0.0.1:__PORT__
      drain-timeout: 40s
      write-timeout: 0s
  endpoints:
    api:
      listener: loopback
      prefixes: ["/api", "/mcp"]
      max-body-bytes: 1048576
    ops:
      listener: loopback
      prefixes: ["/health", "/ready", "/openapi.json"]
ops:
  endpoint: ops
mcp:
  max-result-bytes: 1048576
  max-event-bytes: 1048576
  servers:
    train:
      endpoint: api
      path: /mcp/train
db.sqlite:
  dsn: "file:.merge-train/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
github:
  owner: example
  repo: project
  base-url: https://api.github.com
observe:
  train-endpoint: api
  page-size: 200
  report-window: 24h
  metrics: true
  metrics-timeout: 2s
train:
  default-target: main
  allowed-targets: [main]
  train-capacity: 8
  poll-interval: 20s
  failure-timeout: 30m
`

func defaultConfig() *config {
	return &config{
		tier:        TierL1,
		repoFixture: "linear",
		clockStart:  defaultClockStart,
		githubToken: defaultGitHubToken,
		timeout:     defaultHarnessTimeout,
	}
}

// WithTier selects the test tier; the default is TierL1.
func WithTier(t Tier) Option {
	return func(c *config) { c.tier = t }
}

// WithRepoFixture selects the sandbox repository fixture name or testdata path.
func WithRepoFixture(name string) Option {
	return func(c *config) {
		if name != "" {
			c.repoFixture = name
		}
	}
}

// WithConfigFile overlays a JSON or YAML configuration file on the built-in template.
func WithConfigFile(path string) Option {
	return func(c *config) {
		c.steps = append(c.steps, configStep{file: path, hasFile: true})
	}
}

// WithConfigOverride sets a dotted configuration key, such as train.poll-interval.
func WithConfigOverride(key string, value any) Option {
	return func(c *config) {
		c.steps = append(c.steps, configStep{key: key, value: value, hasOverride: true})
	}
}

// WithClockStart sets the virtual clock's initial time.
func WithClockStart(t time.Time) Option {
	return func(c *config) { c.clockStart = t }
}

// WithGitHubToken sets the GitHub token passed directly to train in L1.
func WithGitHubToken(token string) Option {
	return func(c *config) { c.githubToken = token }
}

// WithMeterProvider injects an observability MeterProvider for metrics recording.
func WithMeterProvider(mp observability.MeterProvider) Option {
	return func(c *config) { c.meterProvider = mp }
}

// WithBinary selects the merge-train binary used by L3; empty builds ./cmd/merge-train.
func WithBinary(path string) Option {
	return func(c *config) { c.binary = path }
}

// WithTimeout sets the default deadline for Start, Stop, WaitIdle, WaitCleanup and Eventually.
func WithTimeout(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.timeout = d
		}
	}
}

func (o *config) buildConfigDocument() (map[string]any, error) {
	doc, err := defaultConfigDocument()
	if err != nil {
		return nil, err
	}
	for _, step := range o.steps {
		switch {
		case step.hasFile:
			override, err := readConfigOverrideFile(step.file)
			if err != nil {
				return nil, err
			}
			mergeConfigMaps(doc, override)
		case step.hasOverride:
			if err := setConfigPath(doc, step.key, normalizeOverrideValue(step.value)); err != nil {
				return nil, err
			}
		}
	}
	return doc, nil
}

func defaultConfigDocument() (map[string]any, error) {
	text := strings.ReplaceAll(projectConfigTemplate, "__PORT__", "0")
	var doc map[string]any
	if err := yamlv3.Unmarshal([]byte(text), &doc); err != nil {
		return nil, fmt.Errorf("testkit: decoding built-in configuration template: %w", err)
	}
	if doc == nil {
		return nil, errors.New("testkit: built-in configuration template is empty")
	}
	return normalizeConfigValue(doc).(map[string]any), nil
}

func readConfigOverrideFile(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("testkit: reading config override %s: %w", path, err)
	}
	var doc map[string]any
	switch strings.ToLower(filepath.Ext(path)) {
	case ".json":
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.UseNumber()
		if err := decoder.Decode(&doc); err != nil {
			return nil, fmt.Errorf("testkit: decoding JSON config override %s: %w", path, err)
		}
		var extra any
		if err := decoder.Decode(&extra); err == nil {
			return nil, fmt.Errorf("testkit: config override %s contains more than one JSON value", path)
		}
	case ".yaml", ".yml":
		if err := yamlv3.Unmarshal(data, &doc); err != nil {
			return nil, fmt.Errorf("testkit: decoding YAML config override %s: %w", path, err)
		}
	default:
		return nil, fmt.Errorf("testkit: config override %s must have a .json, .yaml or .yml extension", path)
	}
	if doc == nil {
		return nil, fmt.Errorf("testkit: config override %s is not an object", path)
	}
	normalized, _ := normalizeConfigValue(doc).(map[string]any)
	return normalizeOverrideDocument(normalized), nil
}

func normalizeConfigValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, child := range v {
			out[key] = normalizeConfigValue(child)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(v))
		for key, child := range v {
			out[fmt.Sprint(key)] = normalizeConfigValue(child)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, child := range v {
			out[i] = normalizeConfigValue(child)
		}
		return out
	case json.Number:
		if i, err := v.Int64(); err == nil {
			if i >= math.MinInt && i <= math.MaxInt {
				return int(i)
			}
			return i
		}
		if f, err := v.Float64(); err == nil {
			return f
		}
		return v.String()
	case int64:
		if v >= math.MinInt && v <= math.MaxInt {
			return int(v)
		}
		return v
	case float64:
		if v == math.Trunc(v) && v >= math.MinInt && v <= math.MaxInt {
			return int(v)
		}
		return v
	default:
		return value
	}
}

func normalizeOverrideDocument(doc map[string]any) map[string]any {
	if dbSection, ok := doc["db"].(map[string]any); ok {
		if sqliteSection, present := dbSection["sqlite"]; present {
			merged := map[string]any{}
			if existing, ok := doc["db.sqlite"].(map[string]any); ok {
				mergeConfigMaps(merged, existing)
			}
			if nested, ok := sqliteSection.(map[string]any); ok {
				mergeConfigMaps(merged, nested)
			} else {
				merged["sqlite"] = sqliteSection
			}
			doc["db.sqlite"] = merged
			delete(dbSection, "sqlite")
			if len(dbSection) == 0 {
				delete(doc, "db")
			}
		}
	}
	for _, namespace := range []string{"train", "observe", "github"} {
		if section, ok := doc[namespace].(map[string]any); ok {
			doc[namespace] = kebabConfigKeys(section)
		}
	}
	if section, ok := doc["db.sqlite"].(map[string]any); ok {
		doc["db.sqlite"] = kebabConfigKeys(section)
	}
	return doc
}

func kebabConfigKeys(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for key, value := range in {
		if child, ok := value.(map[string]any); ok {
			value = kebabConfigKeys(child)
		}
		out[strings.ReplaceAll(key, "_", "-")] = value
	}
	return out
}

func mergeConfigMaps(dst, src map[string]any) {
	for key, value := range src {
		if srcSection, ok := value.(map[string]any); ok {
			if dstSection, present := dst[key].(map[string]any); present {
				mergeConfigMaps(dstSection, srcSection)
				continue
			}
		}
		dst[key] = normalizeConfigValue(value)
	}
}

func normalizeOverrideValue(value any) any {
	switch v := value.(type) {
	case time.Duration:
		return v.String()
	case *int:
		if v == nil {
			return nil
		}
		return *v
	default:
		return normalizeConfigValue(value)
	}
}

func setConfigPath(doc map[string]any, dotted string, value any) error {
	dotted = strings.TrimSpace(dotted)
	if dotted == "" {
		return errors.New("testkit: config override key is empty")
	}
	return setConfigPathFrom(doc, dotted, value)
}

func setConfigPathFrom(current map[string]any, remaining string, value any) error {
	if key, rest, ok := splitExistingConfigKey(current, remaining); ok {
		if rest == "" {
			current[key] = value
			return nil
		}
		section, ok := current[key].(map[string]any)
		if !ok || section == nil {
			section = map[string]any{}
			current[key] = section
		}
		return setConfigPathFrom(section, rest, value)
	}
	head, rest, nested := strings.Cut(remaining, ".")
	if !nested {
		current[remaining] = value
		return nil
	}
	section, ok := current[head].(map[string]any)
	if !ok || section == nil {
		section = map[string]any{}
		current[head] = section
	}
	return setConfigPathFrom(section, rest, value)
}

func splitExistingConfigKey(current map[string]any, remaining string) (string, string, bool) {
	best := ""
	for key := range current {
		if key == remaining || strings.HasPrefix(remaining, key+".") {
			if len(key) > len(best) {
				best = key
			}
		}
	}
	if best == "" {
		return "", "", false
	}
	if best == remaining {
		return best, "", true
	}
	return best, strings.TrimPrefix(remaining, best+"."), true
}

func lookupConfigPath(doc map[string]any, dotted string) (any, bool) {
	if doc == nil {
		return nil, false
	}
	if value, ok := doc[dotted]; ok {
		return value, true
	}
	if key, rest, ok := splitExistingConfigKey(doc, dotted); ok {
		if rest == "" {
			return doc[key], true
		}
		if section, ok := doc[key].(map[string]any); ok {
			return lookupConfigPath(section, rest)
		}
	}
	head, rest, nested := strings.Cut(dotted, ".")
	if !nested {
		return nil, false
	}
	section, ok := doc[head].(map[string]any)
	if !ok {
		return nil, false
	}
	return lookupConfigPath(section, rest)
}

func configStringValue(doc map[string]any, key, def string) (string, error) {
	value, ok := lookupConfigPath(doc, key)
	if !ok || value == nil {
		return def, nil
	}
	text, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("testkit: config %s must be a string, got %T", key, value)
	}
	return text, nil
}

func configIntValue(doc map[string]any, key string, def int) (int, error) {
	value, ok := lookupConfigPath(doc, key)
	if !ok || value == nil {
		return def, nil
	}
	switch v := value.(type) {
	case int:
		return v, nil
	case int64:
		if v < math.MinInt || v > math.MaxInt {
			return 0, fmt.Errorf("testkit: config %s is out of range", key)
		}
		return int(v), nil
	case float64:
		if v != math.Trunc(v) || v < math.MinInt || v > math.MaxInt {
			return 0, fmt.Errorf("testkit: config %s must be an integer, got %v", key, v)
		}
		return int(v), nil
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return 0, fmt.Errorf("testkit: config %s must be an integer, got %q", key, v)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("testkit: config %s must be an integer, got %T", key, value)
	}
}

func configIntPtrValue(doc map[string]any, key string) (*int, error) {
	value, ok := lookupConfigPath(doc, key)
	if !ok || value == nil {
		return nil, nil
	}
	n, err := configIntValue(doc, key, 0)
	if err != nil {
		return nil, err
	}
	return &n, nil
}

func configBoolValue(doc map[string]any, key string, def bool) (bool, error) {
	value, ok := lookupConfigPath(doc, key)
	if !ok || value == nil {
		return def, nil
	}
	switch v := value.(type) {
	case bool:
		return v, nil
	case string:
		parsed, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return false, fmt.Errorf("testkit: config %s must be a boolean, got %q", key, v)
		}
		return parsed, nil
	default:
		return false, fmt.Errorf("testkit: config %s must be a boolean, got %T", key, value)
	}
}

func configStringsValue(doc map[string]any, key string) ([]string, bool, error) {
	value, ok := lookupConfigPath(doc, key)
	if !ok || value == nil {
		return nil, false, nil
	}
	switch v := value.(type) {
	case []string:
		return append([]string(nil), v...), true, nil
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			text, ok := item.(string)
			if !ok {
				return nil, false, fmt.Errorf("testkit: config %s must contain strings, got %T", key, item)
			}
			out = append(out, text)
		}
		return out, true, nil
	case string:
		return []string{v}, true, nil
	default:
		return nil, false, fmt.Errorf("testkit: config %s must be a list of strings, got %T", key, value)
	}
}

func configDurationValue(doc map[string]any, key string, def time.Duration) (time.Duration, error) {
	value, ok := lookupConfigPath(doc, key)
	if !ok || value == nil {
		return def, nil
	}
	switch v := value.(type) {
	case time.Duration:
		return v, nil
	case string:
		parsed, err := parseConfigDuration(v)
		if err != nil {
			return 0, fmt.Errorf("testkit: config %s: %w", key, err)
		}
		return parsed, nil
	default:
		return 0, fmt.Errorf("testkit: config %s must be a duration string, got %T", key, value)
	}
}

func parseConfigDuration(raw string) (time.Duration, error) {
	text := strings.TrimSpace(raw)
	if strings.HasSuffix(text, "d") {
		days, err := strconv.ParseInt(strings.TrimSuffix(text, "d"), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid day duration %q", raw)
		}
		const day = 24 * time.Hour
		if days > math.MaxInt64/int64(day) || days < math.MinInt64/int64(day) {
			return 0, fmt.Errorf("duration %q overflows", raw)
		}
		return time.Duration(days) * day, nil
	}
	parsed, err := time.ParseDuration(text)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q", raw)
	}
	return parsed, nil
}
