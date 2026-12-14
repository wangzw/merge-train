package testkit

import (
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	yamlv3 "go.yaml.in/yaml/v3"

	speedconfig "github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/merge-train/internal/train"
)

const (
	l2HostSchemaModuleName = "testkit-host-schema"
	l2LogSchemaModuleName  = "testkit-log-schema"
)

type l2HostConfigDefaults struct {
	BackupKeep    int    `config:"backup-keep"`
	Daemon        string `config:"daemon"`
	MCPClientName string `config:"mcp-client-name"`
}

func l2HostSchemaModule() core.Module {
	defaults := l2HostConfigDefaults{
		BackupKeep:    5,
		Daemon:        "none",
		MCPClientName: "merge-train",
	}
	return core.Module{
		Name: l2HostSchemaModuleName,
		Resources: []any{speedconfig.Schema{
			Namespace: "host",
			Mounts:    []speedconfig.Mount{{Value: &defaults}},
			Items: map[string]speedconfig.Item{
				"backup-keep": {
					Origins:     speedconfig.OriginPrimary,
					Description: "the number of database backups to keep",
				},
				"daemon": {
					Origins:     speedconfig.OriginPrimary,
					Description: "the managed service kind used to run serve",
				},
				"mcp-client-name": {
					Origins:     speedconfig.OriginPrimary,
					Description: "the MCP client key registered in .mcp.json",
				},
			},
		}},
	}
}

func l2ConfigFilePath(h *Harness) string {
	return filepath.Join(h.projectDir, ".merge-train", "config.yaml")
}

func l2ConfigLocator(path string) string {
	return (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()
}

func l2SQLiteDSN(h *Harness) string {
	uri := (&url.URL{Scheme: "file", Path: filepath.ToSlash(h.stateDB)}).String()
	return uri + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
}

func (h *Harness) prepareL2Layout() error {
	dir := filepath.Join(h.projectDir, ".merge-train")
	for _, path := range []string{
		dir,
		h.logsDir,
		filepath.Join(dir, "backups"),
		filepath.Join(dir, "tmp"),
		filepath.Join(dir, "worktrees"),
	} {
		if err := os.MkdirAll(path, 0o755); err != nil {
			return fmt.Errorf("creating runtime directory %s: %w", path, err)
		}
	}
	gitignore := filepath.Join(dir, ".gitignore")
	if _, err := os.Stat(gitignore); errors.Is(err, os.ErrNotExist) {
		if err := os.WriteFile(gitignore, []byte("*\n!.gitignore\n"), 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", gitignore, err)
		}
	} else if err != nil {
		return fmt.Errorf("inspecting %s: %w", gitignore, err)
	}
	return nil
}

func l2ResolveConfigDocument(h *Harness, lastRendered []byte, preserveProjectConfig bool) (map[string]any, []byte, bool, error) {
	configPath := l2ConfigFilePath(h)
	if preserveProjectConfig || len(lastRendered) > 0 {
		current, err := os.ReadFile(configPath)
		switch {
		case err == nil && (preserveProjectConfig || !bytes.Equal(current, lastRendered)):
			doc, decodeErr := l2DecodeConfigDocument(current)
			if decodeErr != nil {
				return nil, nil, false, decodeErr
			}
			if patchErr := l2ApplyRuntimeConfig(h, doc); patchErr != nil {
				return nil, nil, false, patchErr
			}
			rendered, encodeErr := yamlv3.Marshal(doc)
			if encodeErr != nil {
				return nil, nil, false, fmt.Errorf("testkit: encoding project configuration: %w", encodeErr)
			}
			if writeErr := os.WriteFile(configPath, rendered, 0o644); writeErr != nil {
				return nil, nil, false, fmt.Errorf("writing %s: %w", configPath, writeErr)
			}
			return doc, rendered, true, nil
		case err != nil && !errors.Is(err, os.ErrNotExist):
			return nil, nil, false, fmt.Errorf("reading %s: %w", configPath, err)
		}
	}
	doc, err := h.opt.buildConfigDocument()
	if err != nil {
		return nil, nil, false, err
	}
	if err := l2ApplyRuntimeConfig(h, doc); err != nil {
		return nil, nil, false, err
	}
	rendered, err := yamlv3.Marshal(doc)
	if err != nil {
		return nil, nil, false, fmt.Errorf("testkit: encoding project configuration: %w", err)
	}
	if err := os.WriteFile(configPath, rendered, 0o644); err != nil {
		return nil, nil, false, fmt.Errorf("writing %s: %w", configPath, err)
	}
	return doc, rendered, false, nil
}

func l2DecodeConfigDocument(data []byte) (map[string]any, error) {
	var doc map[string]any
	if err := yamlv3.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("testkit: decoding project configuration: %w", err)
	}
	if doc == nil {
		return nil, errors.New("testkit: project configuration is empty")
	}
	normalized, ok := normalizeConfigValue(doc).(map[string]any)
	if !ok {
		return nil, errors.New("testkit: project configuration is not an object")
	}
	return normalizeOverrideDocument(normalized), nil
}

func l2ApplyRuntimeConfig(h *Harness, doc map[string]any) error {
	if err := setConfigPath(doc, "github.owner", h.githubOwner); err != nil {
		return err
	}
	if err := setConfigPath(doc, "github.repo", h.githubRepo); err != nil {
		return err
	}
	if err := setConfigPath(doc, "github.base-url", h.fake.URL()); err != nil {
		return err
	}
	if err := l2EnsureHTTPConfig(doc); err != nil {
		return err
	}
	if err := setConfigPath(doc, "http.listeners.loopback.address", loopbackEphemeralAddress); err != nil {
		return err
	}
	if err := l2EnsureOpsConfig(doc); err != nil {
		return err
	}
	if err := l2EnsureMCPConfig(doc); err != nil {
		return err
	}
	if err := setConfigPath(doc, "db.sqlite.dsn", l2SQLiteDSN(h)); err != nil {
		return err
	}
	return l2ApplyLogPath(h, doc)
}

func l2EnsureHTTPConfig(doc map[string]any) error {
	httpSection, err := l2EnsureSection(doc, "http", "http")
	if err != nil {
		return err
	}
	listeners, err := l2EnsureSection(httpSection, "listeners", "http.listeners")
	if err != nil {
		return err
	}
	loopback, err := l2EnsureSection(listeners, "loopback", "http.listeners.loopback")
	if err != nil {
		return err
	}
	if _, ok := loopback["address"]; !ok {
		loopback["address"] = loopbackEphemeralAddress
	}
	if _, ok := loopback["drain-timeout"]; !ok {
		loopback["drain-timeout"] = "40s"
	}
	if _, ok := loopback["write-timeout"]; !ok {
		loopback["write-timeout"] = "0s"
	}
	endpoints, err := l2EnsureSection(httpSection, "endpoints", "http.endpoints")
	if err != nil {
		return err
	}
	if err := l2EnsureEndpoint(endpoints, "api", []any{"/api", "/mcp"}, true); err != nil {
		return err
	}
	return l2EnsureEndpoint(endpoints, "ops", []any{"/health", "/ready", "/openapi.json"}, false)
}

func l2EnsureEndpoint(endpoints map[string]any, name string, prefixes []any, bodyLimit bool) error {
	entry, err := l2EnsureSection(endpoints, name, "http.endpoints."+name)
	if err != nil {
		return err
	}
	if _, ok := entry["listener"]; !ok {
		entry["listener"] = "loopback"
	}
	if _, ok := entry["prefixes"]; !ok {
		entry["prefixes"] = prefixes
	}
	if bodyLimit {
		if _, ok := entry["max-body-bytes"]; !ok {
			entry["max-body-bytes"] = 1048576
		}
	}
	return nil
}

func l2EnsureOpsConfig(doc map[string]any) error {
	opsSection, err := l2EnsureSection(doc, "ops", "ops")
	if err != nil {
		return err
	}
	if _, ok := opsSection["endpoint"]; !ok {
		opsSection["endpoint"] = "ops"
	}
	return nil
}

func l2EnsureMCPConfig(doc map[string]any) error {
	mcpSection, err := l2EnsureSection(doc, "mcp", "mcp")
	if err != nil {
		return err
	}
	servers, err := l2EnsureSection(mcpSection, "servers", "mcp.servers")
	if err != nil {
		return err
	}
	trainServer, err := l2EnsureSection(servers, "train", "mcp.servers.train")
	if err != nil {
		return err
	}
	if _, ok := trainServer["endpoint"]; !ok {
		trainServer["endpoint"] = "api"
	}
	if _, ok := trainServer["path"]; !ok {
		trainServer["path"] = "/mcp/train"
	}
	return nil
}

func l2ApplyLogPath(h *Harness, doc map[string]any) error {
	logSection, err := l2EnsureSection(doc, "log", "log")
	if err != nil {
		return err
	}
	if _, ok := logSection["level"]; !ok {
		logSection["level"] = "info"
	}
	outputs := []any(nil)
	if raw, ok := logSection["outputs"]; ok {
		list, ok := raw.([]any)
		if !ok {
			return errors.New("testkit: config log.outputs must be a list")
		}
		outputs = list
	}
	patched := false
	for _, item := range outputs {
		entry, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if to, _ := entry["to"].(string); to == "file" {
			entry["path"] = h.logPath()
			patched = true
		}
	}
	if !patched {
		outputs = append(outputs, map[string]any{
			"to":           "file",
			"format":       "json",
			"path":         h.logPath(),
			"max-size-mb":  100,
			"max-files":    10,
			"max-age-days": 30,
		})
	}
	logSection["outputs"] = outputs
	return nil
}

func l2EnsureSection(parent map[string]any, key, label string) (map[string]any, error) {
	raw, ok := parent[key]
	if !ok || raw == nil {
		section := map[string]any{}
		parent[key] = section
		return section, nil
	}
	section, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("testkit: config %s must be a section", label)
	}
	return section, nil
}

func l2TrainConfigForDocument(h *Harness, doc map[string]any) (train.Config, error) {
	cfg := train.Config{
		DefaultTarget:    "main",
		MaxTargets:       64,
		TrainCapacity:    8,
		PollInterval:     20 * time.Second,
		FailureTimeout:   30 * time.Minute,
		HistoryRetention: 90 * 24 * time.Hour,
		EventRetention:   90 * 24 * time.Hour,
		CleanupInterval:  time.Hour,
		GitHub: train.GitHubConfig{
			Owner:   h.githubOwner,
			Repo:    h.githubRepo,
			BaseURL: h.fake.URL(),
		},
	}
	var err error
	if cfg.DefaultTarget, err = configStringValue(doc, "train.default-target", cfg.DefaultTarget); err != nil {
		return train.Config{}, err
	}
	if allowed, present, err := configStringsValue(doc, "train.allowed-targets"); err != nil {
		return train.Config{}, err
	} else if present {
		cfg.AllowedTargets = allowed
	}
	if cfg.MaxTargets, err = configIntValue(doc, "train.max-targets", cfg.MaxTargets); err != nil {
		return train.Config{}, err
	}
	if cfg.TrainCapacity, err = configIntValue(doc, "train.train-capacity", cfg.TrainCapacity); err != nil {
		return train.Config{}, err
	}
	if cfg.PollInterval, err = configDurationValue(doc, "train.poll-interval", cfg.PollInterval); err != nil {
		return train.Config{}, err
	}
	if cfg.FailureTimeout, err = configDurationValue(doc, "train.failure-timeout", cfg.FailureTimeout); err != nil {
		return train.Config{}, err
	}
	if cfg.MaxConcurrentJobs, err = configIntPtrValue(doc, "train.max-concurrent-jobs"); err != nil {
		return train.Config{}, err
	}
	if labels, present, err := configStringsValue(doc, "train.self-hosted-labels"); err != nil {
		return train.Config{}, err
	} else if present {
		cfg.SelfHostedLabels = labels
	}
	if cfg.HistoryRetention, err = configDurationValue(doc, "train.history-retention", cfg.HistoryRetention); err != nil {
		return train.Config{}, err
	}
	if cfg.EventRetention, err = configDurationValue(doc, "train.event-retention", cfg.EventRetention); err != nil {
		return train.Config{}, err
	}
	if cfg.CleanupInterval, err = configDurationValue(doc, "train.cleanup-interval", cfg.CleanupInterval); err != nil {
		return train.Config{}, err
	}
	return cfg, nil
}
