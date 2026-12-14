package train

import (
	"context"
	"sort"
	"strings"
)

const (
	configTargetSourceConfigured = "configured"
	configTargetSourceImplicit   = "implicit"
)

// Config returns the effective train configuration and the provenance of
// each configured and registered target without exposing GitHub credentials.
func (s *Service) Config(ctx context.Context) (ConfigResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return ConfigResponse{}, newInternalProblem(nil, nil)
	}
	if err := ctx.Err(); err != nil {
		return ConfigResponse{}, contextProblem(s, err)
	}
	configured := configConfiguredTargetNames(s.cfg)
	configuredSet := make(map[string]struct{}, len(configured))
	for _, name := range configured {
		configuredSet[name] = struct{}{}
	}
	implicitSet := make(map[string]struct{})
	if s.store != nil && s.db != nil {
		rows, err := s.store.listTargets(s.db)
		if err != nil {
			return ConfigResponse{}, newStoreProblem(s, "listing targets for config", err)
		}
		repo := s.repoKey()
		for _, row := range rows {
			if row.Repo != repo {
				continue
			}
			if _, ok := configuredSet[row.Target]; ok {
				continue
			}
			implicitSet[row.Target] = struct{}{}
		}
	}
	implicit := make([]string, 0, len(implicitSet))
	for name := range implicitSet {
		implicit = append(implicit, name)
	}
	sort.Strings(implicit)

	targets := make([]TargetConfig, 0, len(configured)+len(implicit))
	for _, name := range configured {
		targets = append(targets, TargetConfig{Name: name, Source: configTargetSourceConfigured})
	}
	for _, name := range implicit {
		targets = append(targets, TargetConfig{Name: name, Source: configTargetSourceImplicit})
	}

	allowed := make([]string, len(s.cfg.AllowedTargets))
	copy(allowed, s.cfg.AllowedTargets)
	labels := make([]string, len(s.cfg.SelfHostedLabels))
	copy(labels, s.cfg.SelfHostedLabels)

	return ConfigResponse{
		DefaultTarget:     s.cfg.DefaultTarget,
		AllowedTargets:    allowed,
		MaxTargets:        s.cfg.MaxTargets,
		Targets:           targets,
		TrainCapacity:     s.cfg.TrainCapacity,
		PollInterval:      formatDuration(s.cfg.PollInterval),
		FailureTimeout:    formatDuration(s.cfg.FailureTimeout),
		MaxConcurrentJobs: cloneInt(s.cfg.MaxConcurrentJobs),
		SelfHostedLabels:  labels,
		HistoryRetention:  formatDuration(s.cfg.HistoryRetention),
		EventRetention:    formatDuration(s.cfg.EventRetention),
		CleanupInterval:   formatDuration(s.cfg.CleanupInterval),
	}, nil
}

func configConfiguredTargetNames(cfg Config) []string {
	names := make([]string, 0, 1+len(cfg.AllowedTargets))
	seen := make(map[string]struct{}, 1+len(cfg.AllowedTargets))
	add := func(name string) {
		if name == "" {
			return
		}
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	add(cfg.DefaultTarget)
	for _, pattern := range cfg.AllowedTargets {
		if !configLiteralPattern(pattern) {
			continue
		}
		add(pattern)
	}
	return names
}

func configLiteralPattern(pattern string) bool {
	return !strings.ContainsAny(pattern, "*?[\\")
}
