package host

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/wangzw/merge-train/internal/problem"
)

const (
	defaultPortRange         = "41000-41999"
	defaultDaemonLabelPrefix = "com.merge-train"
	maxHostConfigInt         = int(^uint(0) >> 1)
)

type hostGlobalConfig struct {
	PortRange         string
	BackupKeep        int
	Daemon            string
	MCPClientName     string
	DaemonLabelPrefix string
}

func defaultGlobalConfig() hostGlobalConfig {
	return hostGlobalConfig{
		PortRange:         defaultPortRange,
		BackupKeep:        defaultBackupKeep,
		Daemon:            defaultDaemon,
		MCPClientName:     defaultMCPClientName,
		DaemonLabelPrefix: defaultDaemonLabelPrefix,
	}
}

func readGlobalConfig(path string) (hostGlobalConfig, error) {
	cfg := defaultGlobalConfig()
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return cfg, nil
		}
		return hostGlobalConfig{}, &problem.ConfigError{
			Key:    "config",
			Value:  path,
			Detail: "global configuration could not be read: " + err.Error(),
		}
	}
	format, err := hostGlobalFormatForPath(path)
	if err != nil {
		return hostGlobalConfig{}, &problem.ConfigError{
			Key:    "config",
			Value:  path,
			Detail: "global configuration format could not be determined: " + err.Error(),
		}
	}
	document, err := format.Unmarshal(data)
	if err != nil {
		return hostGlobalConfig{}, &problem.ConfigError{
			Key:    "config",
			Value:  path,
			Detail: "global configuration could not be parsed: " + err.Error(),
		}
	}
	if len(document) == 0 {
		return cfg, nil
	}
	knownTop := []string{"host"}
	for _, key := range sortedConfigKeys(document) {
		if !slices.Contains(knownTop, key) {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    key,
				Value:  formatHostConfigValue(document[key]),
				Detail: "unknown global configuration section",
			}
		}
	}
	rawHost, present := document["host"]
	if !present {
		return cfg, nil
	}
	section, ok := rawHost.(map[string]any)
	if !ok {
		return hostGlobalConfig{}, &problem.ConfigError{
			Key:    "host",
			Value:  formatHostConfigValue(rawHost),
			Detail: "must be a section holding global configuration keys",
		}
	}
	allowed := map[string]bool{
		"port-range":          true,
		"backup-keep":         true,
		"daemon":              true,
		"mcp-client-name":     true,
		"daemon-label-prefix": true,
	}
	for _, key := range sortedConfigKeys(section) {
		if !allowed[key] {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host." + key,
				Value:  formatHostConfigValue(section[key]),
				Detail: "unknown key",
			}
		}
	}
	if raw, present := section["port-range"]; present {
		value, ok := raw.(string)
		if !ok {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host.port-range",
				Value:  formatHostConfigValue(raw),
				Detail: "must be a port range such as 41000-41999",
			}
		}
		if _, _, err := parsePortRange(value); err != nil {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host.port-range",
				Value:  value,
				Detail: err.Error(),
			}
		}
		cfg.PortRange = value
	}
	if raw, present := section["backup-keep"]; present {
		value, err := configIntValue(raw)
		if err != nil {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host.backup-keep",
				Value:  formatHostConfigValue(raw),
				Detail: "must be an integer",
			}
		}
		if value < 1 {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host.backup-keep",
				Value:  strconv.Itoa(value),
				Detail: "must be at least 1",
			}
		}
		cfg.BackupKeep = value
	}
	if raw, present := section["daemon"]; present {
		value, ok := raw.(string)
		if !ok {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host.daemon",
				Value:  formatHostConfigValue(raw),
				Detail: "must be one of none, auto, launchd or systemd",
			}
		}
		if !isSupportedDaemon(value) {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host.daemon",
				Value:  value,
				Detail: "must be one of none, auto, launchd or systemd",
			}
		}
		cfg.Daemon = value
	}
	if raw, present := section["mcp-client-name"]; present {
		value, ok := raw.(string)
		if !ok || strings.TrimSpace(value) == "" {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host.mcp-client-name",
				Value:  formatHostConfigValue(raw),
				Detail: "must be non-empty",
			}
		}
		cfg.MCPClientName = value
	}
	if raw, present := section["daemon-label-prefix"]; present {
		value, ok := raw.(string)
		if !ok || value == "" {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host.daemon-label-prefix",
				Value:  formatHostConfigValue(raw),
				Detail: "must be non-empty",
			}
		}
		if detail := daemonLabelPrefixDefect(value); detail != "" {
			return hostGlobalConfig{}, &problem.ConfigError{
				Key:    "host.daemon-label-prefix",
				Value:  value,
				Detail: detail,
			}
		}
		cfg.DaemonLabelPrefix = value
	}
	return cfg, nil
}

func sortedConfigKeys[V any](section map[string]V) []string {
	keys := make([]string, 0, len(section))
	for key := range section {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func isSupportedDaemon(value string) bool {
	switch value {
	case "none", "auto", "launchd", "systemd":
		return true
	default:
		return false
	}
}

func daemonLabelPrefixDefect(value string) string {
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '/' || r == '\\' {
			return "must not contain whitespace, control characters, or path separators"
		}
	}
	return ""
}

func configIntValue(raw any) (int, error) {
	switch value := raw.(type) {
	case int:
		return value, nil
	case int8:
		return int(value), nil
	case int16:
		return int(value), nil
	case int32:
		return int(value), nil
	case int64:
		if int64(int(value)) != value {
			return 0, errors.New("integer out of range")
		}
		return int(value), nil
	case uint:
		if value > uint(maxHostConfigInt) {
			return 0, errors.New("integer out of range")
		}
		return int(value), nil
	case uint8:
		return int(value), nil
	case uint16:
		return int(value), nil
	case uint32:
		return int(value), nil
	case uint64:
		if value > uint64(maxHostConfigInt) {
			return 0, errors.New("integer out of range")
		}
		return int(value), nil
	case float32:
		return wholeConfigFloat(float64(value))
	case float64:
		return wholeConfigFloat(value)
	case json.Number:
		if n, err := value.Int64(); err == nil {
			return configIntValue(n)
		}
		f, err := value.Float64()
		if err != nil {
			return 0, err
		}
		return wholeConfigFloat(f)
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return 0, err
		}
		return n, nil
	default:
		return 0, fmt.Errorf("unsupported integer value %T", raw)
	}
}

func wholeConfigFloat(value float64) (int, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) || value != math.Trunc(value) {
		return 0, errors.New("not a whole number")
	}
	if value < -float64(maxHostConfigInt)-1 || value > float64(maxHostConfigInt) {
		return 0, errors.New("integer out of range")
	}
	return int(value), nil
}
