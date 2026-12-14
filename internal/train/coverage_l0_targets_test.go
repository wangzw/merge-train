package train

import (
	"errors"
	"path"
	"reflect"
	"testing"

	"github.com/wangzw/merge-train/internal/problem"
)

func l0BaseValidConfig() Config {
	cfg := defaultConfig()
	cfg.DefaultTarget = "main"
	cfg.AllowedTargets = []string{"main", "integ/*"}
	cfg.GitHub.Owner = "example"
	cfg.GitHub.Repo = "project"
	return cfg
}

func l0RequireConfigError(t *testing.T, err error, key, value, detail string) {
	t.Helper()
	var configErr *problem.ConfigError
	if !errors.As(err, &configErr) || configErr == nil {
		t.Fatalf("error = %v (%T), want *problem.ConfigError", err, err)
	}
	if configErr.Key != key || configErr.Value != value || configErr.Detail != detail {
		t.Fatalf("ConfigError = {Key:%q Value:%q Detail:%q}, want {Key:%q Value:%q Detail:%q}",
			configErr.Key, configErr.Value, configErr.Detail, key, value, detail)
	}
}

// TestL0TargetPatternMatching checks match-all star versus path.Match semantics across target names.
func TestL0TargetPatternMatching(t *testing.T) {
	cases := []struct {
		name     string
		patterns []string
		target   string
		want     bool
	}{
		{name: "bare star simple", patterns: []string{"*"}, target: "main", want: true},
		{name: "bare star single slash", patterns: []string{"*"}, target: "integ/release-1", want: true},
		{name: "bare star nested slash", patterns: []string{"*"}, target: "a/b/c", want: true},
		{name: "bare star dotted", patterns: []string{"*"}, target: "release.v1", want: true},
		{name: "exact match", patterns: []string{"main"}, target: "main", want: true},
		{name: "exact case sensitive", patterns: []string{"main"}, target: "Main", want: false},
		{name: "exact prefix only", patterns: []string{"main"}, target: "main2", want: false},
		{name: "exact with suffix path", patterns: []string{"main"}, target: "main/x", want: false},
		{name: "path star one segment", patterns: []string{"integ/*"}, target: "integ/release-1", want: true},
		{name: "path star empty segment boundary", patterns: []string{"integ/*"}, target: "integ/", want: true},
		{name: "path star does not cross slash", patterns: []string{"integ/*"}, target: "integ/a/b", want: false},
		{name: "path star requires slash", patterns: []string{"integ/*"}, target: "integ", want: false},
		{name: "path star prefix boundary", patterns: []string{"integ/*"}, target: "integration/x", want: false},
		{name: "suffix star concatenates", patterns: []string{"integ*"}, target: "integration", want: true},
		{name: "suffix star empty boundary", patterns: []string{"integ*"}, target: "integ", want: true},
		{name: "suffix star does not cross slash", patterns: []string{"integ*"}, target: "integ/release", want: false},
		{name: "question mark one char", patterns: []string{"release-?"}, target: "release-1", want: true},
		{name: "question mark rejects two chars", patterns: []string{"release-?"}, target: "release-12", want: false},
		{name: "question mark rejects empty", patterns: []string{"release-?"}, target: "release-", want: false},
		{name: "question mark rejects slash", patterns: []string{"release-?"}, target: "release-/", want: false},
		{name: "character class hit one", patterns: []string{"v[12]"}, target: "v1", want: true},
		{name: "character class hit two", patterns: []string{"v[12]"}, target: "v2", want: true},
		{name: "character class miss", patterns: []string{"v[12]"}, target: "v3", want: false},
		{name: "star with literal suffix", patterns: []string{"*.md"}, target: "a.md", want: true},
		{name: "star with suffix no slash", patterns: []string{"*.md"}, target: "docs/a.md", want: false},
		{name: "escaped star literal", patterns: []string{`a\*b`}, target: "a*b", want: true},
		{name: "escaped star rejects other", patterns: []string{`a\*b`}, target: "aXb", want: false},
		{name: "multiple patterns hit exact", patterns: []string{"main", "integ/*"}, target: "main", want: true},
		{name: "multiple patterns hit glob", patterns: []string{"main", "integ/*"}, target: "integ/x", want: true},
		{name: "multiple patterns nested miss", patterns: []string{"main", "integ/*"}, target: "integ/a/b", want: false},
		{name: "multiple patterns other miss", patterns: []string{"main", "integ/*"}, target: "feature/x", want: false},
		{name: "nil patterns miss", patterns: nil, target: "main", want: false},
		{name: "empty patterns miss", patterns: []string{}, target: "main", want: false},
		{name: "invalid pattern does not match", patterns: []string{"["}, target: "[", want: false},
		{name: "invalid pattern does not block later star", patterns: []string{"[", "*"}, target: "any/x", want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := targetAllowed(tc.patterns, tc.target); got != tc.want {
				t.Fatalf("targetAllowed(%v, %q) = %v, want %v", tc.patterns, tc.target, got, tc.want)
			}
			cfg := Config{AllowedTargets: tc.patterns}
			if got := cfg.allowsTarget(tc.target); got != tc.want {
				t.Fatalf("Config.allowsTarget(%q) = %v, want %v", tc.target, got, tc.want)
			}
		})
	}

	if matched, err := path.Match("*", "integ/release-1"); err != nil || matched {
		t.Fatalf("path.Match(\"*\", \"integ/release-1\") = (%v, %v), want (false, nil) to show bare star is special", matched, err)
	}
}

// TestL0TargetConfigNormalization checks allowed-target defaults, copies, pointer cloning, and base URL defaults.
func TestL0TargetConfigNormalization(t *testing.T) {
	unconfigured := Config{DefaultTarget: "main"}
	if unconfigured.allowsTarget("main") {
		t.Fatal("Config.allowsTarget() matched before normalization")
	}
	normalized := normalizeConfig(unconfigured)
	if !reflect.DeepEqual(normalized.AllowedTargets, []string{"main"}) {
		t.Fatalf("normalizeConfig() AllowedTargets = %v, want [main]", normalized.AllowedTargets)
	}
	if !normalized.allowsTarget("main") {
		t.Fatal("normalized Config.allowsTarget(main) = false, want true")
	}

	emptyAllowed := normalizeConfig(Config{DefaultTarget: "main", AllowedTargets: []string{}})
	if !reflect.DeepEqual(emptyAllowed.AllowedTargets, []string{"main"}) {
		t.Fatalf("normalizeConfig() empty slice AllowedTargets = %v, want [main]", emptyAllowed.AllowedTargets)
	}
	noDefault := normalizeConfig(Config{})
	if noDefault.AllowedTargets != nil {
		t.Fatalf("normalizeConfig() zero Config AllowedTargets = %v, want nil", noDefault.AllowedTargets)
	}

	sourceAllowed := []string{"main", "integ/*"}
	sourceLabels := []string{"linux", "gpu"}
	max := 4
	source := Config{
		DefaultTarget:     "main",
		AllowedTargets:    sourceAllowed,
		SelfHostedLabels:  sourceLabels,
		MaxConcurrentJobs: &max,
		GitHub:            GitHubConfig{BaseURL: "https://example.test"},
	}
	got := normalizeConfig(source)
	if !reflect.DeepEqual(got.AllowedTargets, sourceAllowed) || !reflect.DeepEqual(got.SelfHostedLabels, sourceLabels) {
		t.Fatalf("normalizeConfig() slices = allowed %v labels %v, want %v/%v", got.AllowedTargets, got.SelfHostedLabels, sourceAllowed, sourceLabels)
	}
	if got.GitHub.BaseURL != "https://example.test" {
		t.Fatalf("normalizeConfig() BaseURL = %q, want preserved", got.GitHub.BaseURL)
	}
	if got.MaxConcurrentJobs == nil || got.MaxConcurrentJobs == source.MaxConcurrentJobs || *got.MaxConcurrentJobs != 4 {
		t.Fatalf("normalizeConfig() MaxConcurrentJobs = %v, want cloned 4", got.MaxConcurrentJobs)
	}
	*got.MaxConcurrentJobs = 9
	if max != 4 {
		t.Fatalf("mutating normalized MaxConcurrentJobs changed original to %d", max)
	}
	got.AllowedTargets[0] = "mutated"
	got.SelfHostedLabels[0] = "mutated"
	if sourceAllowed[0] != "main" || sourceLabels[0] != "linux" {
		t.Fatalf("mutating normalized slices changed source: allowed %v labels %v", sourceAllowed, sourceLabels)
	}

	baseURL := normalizeConfig(Config{})
	if baseURL.GitHub.BaseURL != defaultGitHubBaseURL {
		t.Fatalf("normalizeConfig() empty BaseURL = %q, want %q", baseURL.GitHub.BaseURL, defaultGitHubBaseURL)
	}
	if baseURL.SelfHostedLabels != nil || baseURL.MaxConcurrentJobs != nil {
		t.Fatalf("normalizeConfig() zero optional fields = %v/%v, want nil/nil", baseURL.SelfHostedLabels, baseURL.MaxConcurrentJobs)
	}
}

// TestL0TargetConfigValidation checks default-target and allowed-target configuration validation.
func TestL0TargetConfigValidation(t *testing.T) {
	cases := []struct {
		name       string
		mutate     func(*Config)
		wantKey    string
		wantValue  string
		wantDetail string
	}{
		{name: "valid base", mutate: func(c *Config) {}},
		{name: "default matched by star", mutate: func(c *Config) { c.DefaultTarget = "release/1"; c.AllowedTargets = []string{"*"} }},
		{name: "default matched by second pattern", mutate: func(c *Config) { c.DefaultTarget = "integ/release-1" }},
		{name: "allowed nil falls back to default", mutate: func(c *Config) { c.AllowedTargets = nil }},
		{name: "allowed empty falls back to default", mutate: func(c *Config) { c.AllowedTargets = []string{} }},
		{name: "default empty", mutate: func(c *Config) { c.DefaultTarget = "" }, wantKey: "train.default-target", wantValue: "", wantDetail: "must be non-empty"},
		{name: "default whitespace", mutate: func(c *Config) { c.DefaultTarget = "   " }, wantKey: "train.default-target", wantValue: "   ", wantDetail: "must be non-empty"},
		{name: "allowed empty pattern", mutate: func(c *Config) { c.AllowedTargets = []string{"main", ""} }, wantKey: "train.allowed-targets", wantValue: "", wantDetail: "pattern must be non-empty"},
		{name: "allowed invalid bracket", mutate: func(c *Config) { c.AllowedTargets = []string{"["} }, wantKey: "train.allowed-targets", wantValue: "[", wantDetail: "pattern is not a valid path.Match pattern"},
		{name: "allowed invalid trailing bracket", mutate: func(c *Config) { c.AllowedTargets = []string{"a["} }, wantKey: "train.allowed-targets", wantValue: "a[", wantDetail: "pattern is not a valid path.Match pattern"},
		{name: "default unmatched", mutate: func(c *Config) { c.DefaultTarget = "release"; c.AllowedTargets = []string{"main"} }, wantKey: "train.default-target", wantValue: "release", wantDetail: "must match allowed-targets"},
		{name: "default glob does not cross slash", mutate: func(c *Config) { c.DefaultTarget = "integ/a/b"; c.AllowedTargets = []string{"integ/*"} }, wantKey: "train.default-target", wantValue: "integ/a/b", wantDetail: "must match allowed-targets"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := l0BaseValidConfig()
			tc.mutate(&cfg)
			err := cfg.validate()
			if tc.wantKey == "" {
				if err != nil {
					t.Fatalf("Config.validate() error = %v, want nil", err)
				}
				return
			}
			l0RequireConfigError(t, err, tc.wantKey, tc.wantValue, tc.wantDetail)
		})
	}
}
