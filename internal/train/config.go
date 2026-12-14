package train

import (
	"errors"
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"
	"time"

	speedconfig "github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
)

// ModuleName is the module name in the speed registry.
const ModuleName = "train"

// ConfigNamespace is where the train configuration items are mounted.
const ConfigNamespace = "train"

const (
	githubConfigNamespace = "github"
	defaultGitHubBaseURL  = "https://api.github.com"
	githubTokenEnv        = "MERGE_TRAIN_GITHUB_TOKEN"

	defaultMaxTargets       = 64
	maxTargetsLimit         = 1000
	defaultTrainCapacity    = 8
	defaultPollInterval     = 20 * time.Second
	defaultFailureTimeout   = 30 * time.Minute
	defaultHistoryRetention = 90 * 24 * time.Hour
	defaultEventRetention   = 90 * 24 * time.Hour
	defaultCleanupInterval  = time.Hour
	minRetention            = 30 * 24 * time.Hour
	minCleanupInterval      = time.Minute

	defaultPollIntervalText     = "20s"
	defaultFailureTimeoutText   = "30m"
	defaultHistoryRetentionText = "90d"
	defaultEventRetentionText   = "90d"
	defaultCleanupIntervalText  = "1h"
)

// Config is the effective train configuration.
type Config struct {
	// DefaultTarget is the target branch registered at startup.
	DefaultTarget string
	// AllowedTargets are the branch name patterns accepted as targets.
	AllowedTargets []string
	// MaxTargets limits the number of registered target records.
	MaxTargets int
	// TrainCapacity limits the number of open segments per target.
	TrainCapacity int
	// PollInterval is the interval between GitHub polls.
	PollInterval time.Duration
	// FailureTimeout is how long a failed segment waits for an action.
	FailureTimeout time.Duration
	// MaxConcurrentJobs limits GitHub-hosted jobs; nil means no limit.
	MaxConcurrentJobs *int
	// SelfHostedLabels names the self-hosted runner labels to discover; empty disables discovery.
	SelfHostedLabels []string
	// HistoryRetention is the retention period for finished segment history.
	HistoryRetention time.Duration
	// EventRetention is the retention period for events.
	EventRetention time.Duration
	// CleanupInterval is the interval between retention cleanup runs.
	CleanupInterval time.Duration
	// GitHub holds the GitHub repository coordinates.
	GitHub GitHubConfig
}

// GitHubConfig holds the GitHub repository coordinates.
type GitHubConfig struct {
	// Owner is the GitHub repository owner.
	Owner string
	// Repo is the GitHub repository name.
	Repo string
	// BaseURL is the GitHub REST root.
	BaseURL string
}

type trainConfigDocument struct {
	DefaultTarget     string   `config:"default-target"`
	AllowedTargets    []string `config:"allowed-targets"`
	MaxTargets        int      `config:"max-targets"`
	TrainCapacity     int      `config:"train-capacity"`
	PollInterval      string   `config:"poll-interval"`
	FailureTimeout    string   `config:"failure-timeout"`
	MaxConcurrentJobs *int     `config:"max-concurrent-jobs"`
	SelfHostedLabels  []string `config:"self-hosted-labels"`
	HistoryRetention  string   `config:"history-retention"`
	EventRetention    string   `config:"event-retention"`
	CleanupInterval   string   `config:"cleanup-interval"`
}

type githubConfigDocument struct {
	Owner   string `config:"owner"`
	Repo    string `config:"repo"`
	BaseURL string `config:"base-url"`
}

func defaultConfig() Config {
	return Config{
		MaxTargets:       defaultMaxTargets,
		TrainCapacity:    defaultTrainCapacity,
		PollInterval:     defaultPollInterval,
		FailureTimeout:   defaultFailureTimeout,
		HistoryRetention: defaultHistoryRetention,
		EventRetention:   defaultEventRetention,
		CleanupInterval:  defaultCleanupInterval,
		GitHub:           GitHubConfig{BaseURL: defaultGitHubBaseURL},
	}
}

func defaultTrainConfigDocument() trainConfigDocument {
	return trainConfigDocument{
		MaxTargets:       defaultMaxTargets,
		TrainCapacity:    defaultTrainCapacity,
		PollInterval:     defaultPollIntervalText,
		FailureTimeout:   defaultFailureTimeoutText,
		HistoryRetention: defaultHistoryRetentionText,
		EventRetention:   defaultEventRetentionText,
		CleanupInterval:  defaultCleanupIntervalText,
	}
}

func defaultGitHubConfigDocument() githubConfigDocument {
	return githubConfigDocument{BaseURL: defaultGitHubBaseURL}
}

func trainConfigSchema() speedconfig.Schema {
	defaults := defaultTrainConfigDocument()
	return speedconfig.Schema{
		Namespace: ConfigNamespace,
		Mounts:    []speedconfig.Mount{{Value: &defaults}},
		Items: map[string]speedconfig.Item{
			"default-target": {
				Origins:     speedconfig.OriginPrimary,
				Required:    true,
				Description: "the default target branch name",
			},
			"allowed-targets": {
				Origins:     speedconfig.OriginPrimary,
				Description: "branch name patterns allowed as targets",
			},
			"max-targets": {
				Origins:     speedconfig.OriginPrimary,
				Description: "maximum number of registered target records",
			},
			"train-capacity": {
				Origins:     speedconfig.OriginPrimary,
				Description: "maximum number of open segments per target",
			},
			"poll-interval": {
				Origins:     speedconfig.OriginPrimary,
				Description: "interval between GitHub polls",
			},
			"failure-timeout": {
				Origins:     speedconfig.OriginPrimary,
				Description: "time a failed segment waits for an action",
			},
			"max-concurrent-jobs": {
				Origins:     speedconfig.OriginPrimary,
				Description: "maximum number of GitHub-hosted jobs",
			},
			"self-hosted-labels": {
				Origins:     speedconfig.OriginPrimary,
				Description: "self-hosted runner labels to discover",
			},
			"history-retention": {
				Origins:     speedconfig.OriginPrimary,
				Description: "retention period for finished segment history",
			},
			"event-retention": {
				Origins:     speedconfig.OriginPrimary,
				Description: "retention period for events",
			},
			"cleanup-interval": {
				Origins:     speedconfig.OriginPrimary,
				Description: "interval between retention cleanup runs",
			},
		},
	}
}

func githubConfigSchema() speedconfig.Schema {
	defaults := defaultGitHubConfigDocument()
	return speedconfig.Schema{
		Namespace: githubConfigNamespace,
		Mounts:    []speedconfig.Mount{{Value: &defaults}},
		Items: map[string]speedconfig.Item{
			"owner": {
				Origins:     speedconfig.OriginPrimary,
				Description: "the GitHub repository owner",
			},
			"repo": {
				Origins:     speedconfig.OriginPrimary,
				Description: "the GitHub repository name",
			},
			"base-url": {
				Origins:     speedconfig.OriginPrimary,
				Description: "the GitHub REST root",
			},
		},
	}
}

func readConfig(reg *core.Registry) (Config, error) {
	reader, err := core.Resolve[speedconfig.Reader](reg)
	if err != nil {
		return Config{}, fmt.Errorf("train: taking up the configuration reader: %w", err)
	}
	return decodeConfig(reader)
}

func decodeConfig(reader speedconfig.Reader) (Config, error) {
	trainDoc := defaultTrainConfigDocument()
	if err := reader.Decode(ConfigNamespace, &trainDoc); err != nil {
		return Config{}, mapConfigDecodeError(err)
	}
	githubDoc := defaultGitHubConfigDocument()
	if err := reader.Decode(githubConfigNamespace, &githubDoc); err != nil {
		return Config{}, mapConfigDecodeError(err)
	}
	return configFromDocuments(trainDoc, githubDoc)
}

func mapConfigDecodeError(err error) error {
	if errors.Is(err, speedconfig.ErrMissingRequired) {
		return newConfigError("train.default-target", "", "is required")
	}
	return err
}

func configFromDocuments(trainDoc trainConfigDocument, githubDoc githubConfigDocument) (Config, error) {
	cfg := Config{
		DefaultTarget:     trainDoc.DefaultTarget,
		AllowedTargets:    append([]string(nil), trainDoc.AllowedTargets...),
		MaxTargets:        trainDoc.MaxTargets,
		TrainCapacity:     trainDoc.TrainCapacity,
		MaxConcurrentJobs: cloneInt(trainDoc.MaxConcurrentJobs),
		SelfHostedLabels:  append([]string(nil), trainDoc.SelfHostedLabels...),
		GitHub: GitHubConfig{
			Owner:   githubDoc.Owner,
			Repo:    githubDoc.Repo,
			BaseURL: githubDoc.BaseURL,
		},
	}
	var err error
	if cfg.PollInterval, err = parsePositiveDuration("train.poll-interval", trainDoc.PollInterval); err != nil {
		return Config{}, err
	}
	if cfg.FailureTimeout, err = parsePositiveDuration("train.failure-timeout", trainDoc.FailureTimeout); err != nil {
		return Config{}, err
	}
	if cfg.HistoryRetention, err = parseRetention("train.history-retention", trainDoc.HistoryRetention); err != nil {
		return Config{}, err
	}
	if cfg.EventRetention, err = parseRetention("train.event-retention", trainDoc.EventRetention); err != nil {
		return Config{}, err
	}
	if cfg.CleanupInterval, err = parseCleanupInterval("train.cleanup-interval", trainDoc.CleanupInterval); err != nil {
		return Config{}, err
	}
	cfg = normalizeConfig(cfg)
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func normalizeConfig(c Config) Config {
	if len(c.AllowedTargets) == 0 && c.DefaultTarget != "" {
		c.AllowedTargets = []string{c.DefaultTarget}
	} else if c.AllowedTargets != nil {
		c.AllowedTargets = append([]string(nil), c.AllowedTargets...)
	}
	if c.SelfHostedLabels != nil {
		c.SelfHostedLabels = append([]string(nil), c.SelfHostedLabels...)
	}
	c.MaxConcurrentJobs = cloneInt(c.MaxConcurrentJobs)
	if c.GitHub.BaseURL == "" {
		c.GitHub.BaseURL = defaultGitHubBaseURL
	}
	return c
}

func cloneInt(v *int) *int {
	if v == nil {
		return nil
	}
	copied := *v
	return &copied
}

func (c Config) validate() error {
	if strings.TrimSpace(c.DefaultTarget) == "" {
		return newConfigError("train.default-target", c.DefaultTarget, "must be non-empty")
	}
	allowed := c.AllowedTargets
	if len(allowed) == 0 {
		allowed = []string{c.DefaultTarget}
	}
	for _, pattern := range allowed {
		if pattern == "" {
			return newConfigError("train.allowed-targets", pattern, "pattern must be non-empty")
		}
		if _, err := path.Match(pattern, ""); err != nil {
			return newConfigError("train.allowed-targets", pattern, "pattern is not a valid path.Match pattern")
		}
	}
	if !targetAllowed(allowed, c.DefaultTarget) {
		return newConfigError("train.default-target", c.DefaultTarget, "must match allowed-targets")
	}
	if c.MaxTargets < 1 || c.MaxTargets > maxTargetsLimit {
		return newConfigError("train.max-targets", strconv.Itoa(c.MaxTargets), "must be between 1 and 1000")
	}
	if c.TrainCapacity < 1 {
		return newConfigError("train.train-capacity", strconv.Itoa(c.TrainCapacity), "must be at least 1")
	}
	if c.PollInterval <= 0 {
		return newConfigError("train.poll-interval", formatDuration(c.PollInterval), "must be greater than 0")
	}
	if c.FailureTimeout <= 0 {
		return newConfigError("train.failure-timeout", formatDuration(c.FailureTimeout), "must be greater than 0")
	}
	if c.MaxConcurrentJobs != nil && *c.MaxConcurrentJobs < 1 {
		return newConfigError("train.max-concurrent-jobs", strconv.Itoa(*c.MaxConcurrentJobs), "must be at least 1")
	}
	seenLabels := make(map[string]struct{}, len(c.SelfHostedLabels))
	for _, label := range c.SelfHostedLabels {
		if strings.TrimSpace(label) == "" {
			return newConfigError("train.self-hosted-labels", label, "labels must be non-empty")
		}
		if strings.EqualFold(strings.TrimSpace(label), "hosted") {
			return newConfigError("train.self-hosted-labels", label, "must not contain the hosted pool")
		}
		if _, duplicate := seenLabels[label]; duplicate {
			return newConfigError("train.self-hosted-labels", label, "labels must be unique")
		}
		seenLabels[label] = struct{}{}
	}
	if c.HistoryRetention < minRetention {
		return newConfigError("train.history-retention", formatDuration(c.HistoryRetention), "must be at least 30d")
	}
	if c.EventRetention < minRetention {
		return newConfigError("train.event-retention", formatDuration(c.EventRetention), "must be at least 30d")
	}
	if c.CleanupInterval < minCleanupInterval {
		return newConfigError("train.cleanup-interval", formatDuration(c.CleanupInterval), "must be at least 1m")
	}
	return nil
}

func (c Config) allowsTarget(target string) bool {
	return targetAllowed(c.AllowedTargets, target)
}

func targetAllowed(patterns []string, target string) bool {
	for _, pattern := range patterns {
		if pattern == "*" {
			return true
		}
		if matched, err := path.Match(pattern, target); err == nil && matched {
			return true
		}
	}
	return false
}

func parsePositiveDuration(key, raw string) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, newConfigError(key, raw, "must be a Go duration such as 20s")
	}
	if d <= 0 {
		return 0, newConfigError(key, raw, "must be greater than 0")
	}
	return d, nil
}

func parseRetention(key, raw string) (time.Duration, error) {
	d, err := parseRetentionText(raw)
	if err != nil {
		return 0, newConfigError(key, raw, "must be a duration such as 30d or 720h")
	}
	if d < minRetention {
		return 0, newConfigError(key, raw, "must be at least 30d")
	}
	return d, nil
}

func parseRetentionText(raw string) (time.Duration, error) {
	if strings.HasSuffix(raw, "d") {
		daysText := strings.TrimSuffix(raw, "d")
		days, err := strconv.ParseInt(daysText, 10, 64)
		if err != nil {
			return 0, err
		}
		day := int64(24 * time.Hour)
		if days > math.MaxInt64/day || days < math.MinInt64/day {
			return 0, errors.New("duration overflows")
		}
		return time.Duration(days) * (24 * time.Hour), nil
	}
	return time.ParseDuration(raw)
}

func parseCleanupInterval(key, raw string) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, newConfigError(key, raw, "must be a Go duration such as 1h")
	}
	if d < minCleanupInterval {
		return 0, newConfigError(key, raw, "must be at least 1m")
	}
	return d, nil
}

func formatDuration(d time.Duration) string {
	if d > 0 && d%(24*time.Hour) == 0 {
		return strconv.FormatInt(int64(d/(24*time.Hour)), 10) + "d"
	}
	s := d.String()
	switch {
	case strings.HasSuffix(s, "h0m0s"):
		s = strings.TrimSuffix(s, "h0m0s") + "h"
	case strings.HasSuffix(s, "m0s"):
		s = strings.TrimSuffix(s, "m0s") + "m"
	}
	if i := strings.Index(s, "h0m"); i >= 0 {
		s = s[:i+1] + s[i+3:]
	}
	return s
}
