package host

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	speedconfig "github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	yamlformat "github.com/vislake/speed/pkg/config/format/yaml"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	sqlite "github.com/vislake/speed/pkg/db/sqlite"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	speedmcp "github.com/vislake/speed/pkg/mcp"
	"github.com/vislake/speed/pkg/observability/otel"
	"github.com/vislake/speed/pkg/observability/otlp"
	"github.com/vislake/speed/pkg/observability/stdout"
	"github.com/vislake/speed/pkg/ops"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/observe"
	"github.com/wangzw/merge-train/internal/problem"
	"github.com/wangzw/merge-train/internal/train"
)

const (
	minMCPResultBytes = int64(1048576)
	minMCPEventBytes  = int64(262144)
	minDrainTimeout   = 30 * time.Second
	defaultMCPResult  = int64(1048576)

	defaultGitHubBaseURL = "https://api.github.com"
)

type observabilityModules struct {
	OTel   bool
	OTLP   bool
	Stdout bool
}

type configSnapshot struct {
	Path           string
	ListenAddress  string
	MCPPath        string
	MCPURL         string
	BackupKeep     int
	Daemon         string
	MCPClientName  string
	ObserveMetrics bool
	Observability  observabilityModules
}

func loadValidatedConfig(ctx context.Context, paths runtimePaths, serve bool) (*core.Registry, configSnapshot, error) {
	var snapshot configSnapshot
	data, err := os.ReadFile(paths.Config)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, snapshot, &problem.ConfigError{
				Key:    "config",
				Value:  paths.Config,
				Detail: "project configuration is missing; run setup to generate it",
			}
		}
		return nil, snapshot, &problem.ConfigError{
			Key:    "config",
			Value:  paths.Config,
			Detail: "project configuration could not be read: " + err.Error(),
		}
	}
	document, err := parseProjectConfigBytes(data, paths.Config)
	if err != nil {
		return nil, snapshot, err
	}
	observability, err := selectObservabilityModules(document)
	if err != nil {
		return nil, snapshot, err
	}
	if raw, present := document["db.sqlite"]; present && raw == nil {
		return nil, snapshot, &problem.ConfigError{
			Key:    "db.sqlite.dsn",
			Value:  "",
			Detail: "is required and must resolve to " + paths.Database,
		}
	}

	registry := core.New()
	registerHostModules(registry, serve)

	absoluteConfig := paths.Config
	if absolute, absErr := filepath.Abs(paths.Config); absErr == nil {
		absoluteConfig = absolute
	}
	locator := (&url.URL{Scheme: "file", Path: filepath.ToSlash(absoluteConfig)}).String()
	reader, err := speedconfig.Load(ctx, registry, []string{"--config", locator})
	if err != nil {
		return nil, snapshot, hostConfigLoadError(paths.Config, err)
	}
	registry.Supply(reader, speedconfig.ModuleName)

	snapshot, err = validateHostConfiguration(reader, paths, document, observability)
	if err != nil {
		return nil, configSnapshot{}, err
	}
	return registry, snapshot, nil
}

func registerHostModules(registry *core.Registry, serve bool) {
	registry.Register(speedconfig.Module())
	registry.Register(yamlformat.Module())
	registry.Register(jsonformat.Module())
	registry.Register(filesource.Module())
	registry.Register(speedlog.Module())
	registry.Register(sqlite.Module())
	registry.Register(speedhttp.Module())
	registry.Register(speedmcp.Module())
	registry.Register(ops.Module())
	registry.Register(Module())
	registry.Register(train.Module())
	registry.Register(observe.Module())
	registry.Register(otel.Module())
	registry.Register(otlp.Module())
	registry.Register(stdout.Module())
	if serve {
		registry.Register(metrics.Module())
		registry.Register(problem.Module())
	}
}

func hostConfigLoadError(path string, err error) error {
	var configErr *problem.ConfigError
	if errors.As(err, &configErr) {
		return configErr
	}
	return &problem.ConfigError{
		Key:    "config",
		Value:  path,
		Detail: err.Error(),
	}
}

func selectObservabilityModules(document map[string]any) (observabilityModules, error) {
	var modules observabilityModules
	raw, found := document["observability"]
	if !found {
		return modules, nil
	}
	section, ok := raw.(map[string]any)
	if !ok {
		return modules, &problem.ConfigError{
			Key:    "observability",
			Value:  formatHostConfigValue(raw),
			Detail: "must be a section holding observability settings",
		}
	}
	for _, key := range sortedConfigKeys(section) {
		value := section[key]
		var flag *bool
		switch key {
		case "otel":
			flag = &modules.OTel
		case "otlp":
			flag = &modules.OTLP
		case "stdout":
			flag = &modules.Stdout
		default:
			return modules, &problem.ConfigError{
				Key:    "observability." + key,
				Value:  formatHostConfigValue(value),
				Detail: "unknown observability key",
			}
		}
		if _, ok := value.(map[string]any); !ok {
			return modules, &problem.ConfigError{
				Key:    "observability." + key,
				Value:  formatHostConfigValue(value),
				Detail: "must be a section holding observability settings",
			}
		}
		*flag = true
	}
	if modules.OTLP || modules.Stdout {
		modules.OTel = true
	}
	return modules, nil
}

type httpFixedConfig struct {
	Listeners map[string]map[string]any `config:"listeners"`
	Endpoints map[string]map[string]any `config:"endpoints"`
}

var httpListenerKeys = map[string]struct{}{
	"address":             {},
	"read-header-timeout": {},
	"read-timeout":        {},
	"write-timeout":       {},
	"idle-timeout":        {},
	"drain-timeout":       {},
	"tls-cert-file":       {},
	"tls-key-file":        {},
}

var httpEndpointKeys = map[string]struct{}{
	"listener":          {},
	"prefixes":          {},
	"max-body-bytes":    {},
	"trusted-proxies":   {},
	"remote-ip-headers": {},
}

type endpointRouting struct {
	listener string
	prefixes []string
}

func rejectUnknownEntryKeys(entry map[string]any, allowed map[string]struct{}, keyBase string) error {
	for _, key := range sortedConfigKeys(entry) {
		if _, ok := allowed[key]; ok {
			continue
		}
		return &problem.ConfigError{
			Key:    keyBase + "." + key,
			Value:  formatHostConfigValue(entry[key]),
			Detail: "unknown key",
		}
	}
	return nil
}

func validateHostConfiguration(reader speedconfig.Reader, paths runtimePaths, document map[string]any, observability observabilityModules) (configSnapshot, error) {
	snapshot := configSnapshot{
		Path:           paths.Config,
		BackupKeep:     defaultBackupKeep,
		Daemon:         defaultDaemon,
		MCPClientName:  defaultMCPClientName,
		ObserveMetrics: true,
		Observability:  observability,
	}

	backupDoc := struct {
		BackupKeep int `config:"backup-keep"`
	}{BackupKeep: defaultBackupKeep}
	if err := reader.Decode(hostModuleName, &backupDoc); err != nil {
		return configSnapshot{}, hostDecodeError("host.backup-keep", document, []string{"host", "backup-keep"}, err)
	}
	if backupDoc.BackupKeep < 1 {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "host.backup-keep",
			Value:  strconv.Itoa(backupDoc.BackupKeep),
			Detail: "must be at least 1",
		}
	}
	snapshot.BackupKeep = backupDoc.BackupKeep

	daemonDoc := struct {
		Daemon string `config:"daemon"`
	}{Daemon: defaultDaemon}
	if err := reader.Decode(hostModuleName, &daemonDoc); err != nil {
		return configSnapshot{}, hostDecodeError("host.daemon", document, []string{"host", "daemon"}, err)
	}
	if !isSupportedDaemon(daemonDoc.Daemon) {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "host.daemon",
			Value:  daemonDoc.Daemon,
			Detail: "must be one of none, auto, launchd or systemd",
		}
	}
	snapshot.Daemon = daemonDoc.Daemon

	clientDoc := struct {
		MCPClientName string `config:"mcp-client-name"`
	}{MCPClientName: defaultMCPClientName}
	if err := reader.Decode(hostModuleName, &clientDoc); err != nil {
		return configSnapshot{}, hostDecodeError("host.mcp-client-name", document, []string{"host", "mcp-client-name"}, err)
	}
	if strings.TrimSpace(clientDoc.MCPClientName) == "" {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "host.mcp-client-name",
			Value:  clientDoc.MCPClientName,
			Detail: "must be non-empty",
		}
	}
	snapshot.MCPClientName = clientDoc.MCPClientName

	var httpCfg httpFixedConfig
	if err := reader.Decode("http", &httpCfg); err != nil {
		return configSnapshot{}, hostDecodeError("http", document, []string{"http"}, err)
	}
	listenerAddresses := make(map[string]string, len(httpCfg.Listeners))
	if _, ok := httpCfg.Listeners["loopback"]; !ok {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "http.listeners.loopback.address",
			Value:  "",
			Detail: "listener loopback is required",
		}
	}
	for _, name := range sortedConfigKeys(httpCfg.Listeners) {
		entry := httpCfg.Listeners[name]
		if err := rejectUnknownEntryKeys(entry, httpListenerKeys, "http.listeners."+name); err != nil {
			return configSnapshot{}, err
		}
		addressKey := "http.listeners." + name + ".address"
		rawAddress, present := entry["address"]
		if !present || rawAddress == nil {
			return configSnapshot{}, &problem.ConfigError{
				Key:    addressKey,
				Value:  "",
				Detail: "must be a loopback address with a non-zero port",
			}
		}
		address, ok := rawAddress.(string)
		if !ok {
			return configSnapshot{}, &problem.ConfigError{
				Key:    addressKey,
				Value:  formatHostConfigValue(rawAddress),
				Detail: "must be a loopback address with a non-zero port",
			}
		}
		if _, _, err := parseLoopbackListenAddress(address); err != nil {
			return configSnapshot{}, &problem.ConfigError{
				Key:    addressKey,
				Value:  address,
				Detail: err.Error(),
			}
		}
		listenerAddresses[name] = address
		if _, err := parseRequiredDuration(entry, "drain-timeout", "http.listeners."+name+".drain-timeout", minDrainTimeout, false); err != nil {
			return configSnapshot{}, err
		}
		if _, err := parseRequiredDuration(entry, "write-timeout", "http.listeners."+name+".write-timeout", 0, true); err != nil {
			return configSnapshot{}, err
		}
	}
	snapshot.ListenAddress = listenerAddresses["loopback"]

	endpointRoutes := make(map[string]endpointRouting, len(httpCfg.Endpoints))
	for _, required := range []string{"api", "ops"} {
		if _, ok := httpCfg.Endpoints[required]; !ok {
			return configSnapshot{}, &problem.ConfigError{
				Key:    "http.endpoints." + required,
				Value:  "",
				Detail: "endpoint is required",
			}
		}
	}
	for _, name := range sortedConfigKeys(httpCfg.Endpoints) {
		entry := httpCfg.Endpoints[name]
		keyBase := "http.endpoints." + name
		if err := rejectUnknownEntryKeys(entry, httpEndpointKeys, keyBase); err != nil {
			return configSnapshot{}, err
		}
		rawListener, present := entry["listener"]
		if !present || rawListener == nil {
			return configSnapshot{}, &problem.ConfigError{
				Key:    keyBase + ".listener",
				Value:  "",
				Detail: "must reference a declared loopback listener",
			}
		}
		listenerName, ok := rawListener.(string)
		if !ok {
			return configSnapshot{}, &problem.ConfigError{
				Key:    keyBase + ".listener",
				Value:  formatHostConfigValue(rawListener),
				Detail: "must be a string listener name",
			}
		}
		if _, exists := listenerAddresses[listenerName]; !exists || listenerName == "" {
			return configSnapshot{}, &problem.ConfigError{
				Key:    keyBase + ".listener",
				Value:  listenerName,
				Detail: "must reference a declared loopback listener",
			}
		}
		prefixes, err := parsePrefixList(entry, keyBase+".prefixes")
		if err != nil {
			return configSnapshot{}, err
		}
		endpointRoutes[name] = endpointRouting{listener: listenerName, prefixes: prefixes}
	}

	apiRoutes := []string{"/api", "/mcp"}
	opsRoutes := []string{"/health", "/ready", "/openapi.json"}
	if err := ensureEndpointPrefixes("api", endpointRoutes["api"].prefixes, apiRoutes); err != nil {
		return configSnapshot{}, err
	}
	if err := ensureEndpointPrefixes("ops", endpointRoutes["ops"].prefixes, opsRoutes); err != nil {
		return configSnapshot{}, err
	}
	if err := validateEndpointRouting(endpointRoutes); err != nil {
		return configSnapshot{}, err
	}
	for _, route := range apiRoutes {
		if err := ensureEndpointRouteOwnership("api", route, endpointRoutes); err != nil {
			return configSnapshot{}, err
		}
	}

	opsDoc := struct {
		Endpoint string `config:"endpoint"`
	}{Endpoint: "ops"}
	if err := reader.Decode("ops", &opsDoc); err != nil {
		return configSnapshot{}, hostDecodeError("ops.endpoint", document, []string{"ops", "endpoint"}, err)
	}
	if _, exists := endpointRoutes[opsDoc.Endpoint]; !exists || opsDoc.Endpoint == "" {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "ops.endpoint",
			Value:  opsDoc.Endpoint,
			Detail: "must name a declared endpoint",
		}
	}
	if err := ensureEndpointPrefixes(opsDoc.Endpoint, endpointRoutes[opsDoc.Endpoint].prefixes, opsRoutes); err != nil {
		return configSnapshot{}, err
	}
	for _, route := range opsRoutes {
		if err := ensureEndpointRouteOwnership(opsDoc.Endpoint, route, endpointRoutes); err != nil {
			return configSnapshot{}, err
		}
	}

	resultBytesDoc := struct {
		MaxResultBytes int64 `config:"max-result-bytes"`
	}{MaxResultBytes: defaultMCPResult}
	if err := reader.Decode("mcp", &resultBytesDoc); err != nil {
		return configSnapshot{}, hostDecodeError("mcp.max-result-bytes", document, []string{"mcp", "max-result-bytes"}, err)
	}
	if resultBytesDoc.MaxResultBytes < minMCPResultBytes {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.max-result-bytes",
			Value:  strconv.FormatInt(resultBytesDoc.MaxResultBytes, 10),
			Detail: fmt.Sprintf("must be at least %d", minMCPResultBytes),
		}
	}
	eventBytesDoc := struct {
		MaxEventBytes int64 `config:"max-event-bytes"`
	}{MaxEventBytes: defaultMCPResult}
	if err := reader.Decode("mcp", &eventBytesDoc); err != nil {
		return configSnapshot{}, hostDecodeError("mcp.max-event-bytes", document, []string{"mcp", "max-event-bytes"}, err)
	}
	if eventBytesDoc.MaxEventBytes < minMCPEventBytes {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.max-event-bytes",
			Value:  strconv.FormatInt(eventBytesDoc.MaxEventBytes, 10),
			Detail: fmt.Sprintf("must be at least %d", minMCPEventBytes),
		}
	}

	var mcpDoc struct {
		Servers map[string]map[string]any `config:"servers"`
	}
	if err := reader.Decode("mcp", &mcpDoc); err != nil {
		return configSnapshot{}, hostDecodeError("mcp.servers", document, []string{"mcp", "servers"}, err)
	}
	trainServer, ok := mcpDoc.Servers["train"]
	if !ok {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.servers.train",
			Value:  "",
			Detail: "MCP server train is required",
		}
	}
	for _, key := range sortedConfigKeys(trainServer) {
		if key != "endpoint" && key != "path" {
			return configSnapshot{}, &problem.ConfigError{
				Key:    "mcp.servers.train." + key,
				Value:  formatHostConfigValue(trainServer[key]),
				Detail: "unknown key",
			}
		}
	}
	rawEndpoint, present := trainServer["endpoint"]
	if !present || rawEndpoint == nil {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.servers.train.endpoint",
			Value:  "",
			Detail: "must name a declared endpoint",
		}
	}
	serverEndpoint, ok := rawEndpoint.(string)
	if !ok || serverEndpoint == "" {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.servers.train.endpoint",
			Value:  formatHostConfigValue(rawEndpoint),
			Detail: "must name a declared endpoint",
		}
	}
	serverRoute, endpointExists := endpointRoutes[serverEndpoint]
	if !endpointExists {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.servers.train.endpoint",
			Value:  serverEndpoint,
			Detail: "must name a declared endpoint",
		}
	}
	rawPath, present := trainServer["path"]
	if !present || rawPath == nil {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.servers.train.path",
			Value:  "",
			Detail: "must be a non-empty route path",
		}
	}
	mcpPath, ok := rawPath.(string)
	if !ok || mcpPath == "" {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.servers.train.path",
			Value:  formatHostConfigValue(rawPath),
			Detail: "must be a non-empty route path",
		}
	}
	if !strings.HasPrefix(mcpPath, "/") {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.servers.train.path",
			Value:  mcpPath,
			Detail: "must start with \"/\"",
		}
	}
	if !prefixesCoverPath(serverRoute.prefixes, mcpPath) {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.servers.train.path",
			Value:  mcpPath,
			Detail: fmt.Sprintf("must fall within the prefixes of endpoint %q", serverEndpoint),
		}
	}
	if owner, ownerPrefix := endpointRouteOwner(endpointRoutes, serverRoute.listener, mcpPath); owner != serverEndpoint {
		detail := fmt.Sprintf("must be selected by endpoint %q, but no endpoint claims it", serverEndpoint)
		if owner != "" {
			detail = fmt.Sprintf("must be selected by endpoint %q, but endpoint %q claims prefix %q", serverEndpoint, owner, ownerPrefix)
		}
		return configSnapshot{}, &problem.ConfigError{
			Key:    "mcp.servers.train.path",
			Value:  mcpPath,
			Detail: detail,
		}
	}
	snapshot.MCPPath = mcpPath
	snapshot.MCPURL = "http://" + listenerAddresses[serverRoute.listener] + mcpPath

	ownerDoc := struct {
		Owner string `config:"owner"`
	}{}
	if err := reader.Decode("github", &ownerDoc); err != nil {
		return configSnapshot{}, hostDecodeError("github.owner", document, []string{"github", "owner"}, err)
	}
	if strings.TrimSpace(ownerDoc.Owner) == "" {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "github.owner",
			Value:  ownerDoc.Owner,
			Detail: "must be non-empty",
		}
	}
	repoDoc := struct {
		Repo string `config:"repo"`
	}{}
	if err := reader.Decode("github", &repoDoc); err != nil {
		return configSnapshot{}, hostDecodeError("github.repo", document, []string{"github", "repo"}, err)
	}
	if strings.TrimSpace(repoDoc.Repo) == "" {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "github.repo",
			Value:  repoDoc.Repo,
			Detail: "must be non-empty",
		}
	}
	baseURLDoc := struct {
		BaseURL string `config:"base-url"`
	}{BaseURL: defaultGitHubBaseURL}
	if err := reader.Decode("github", &baseURLDoc); err != nil {
		return configSnapshot{}, hostDecodeError("github.base-url", document, []string{"github", "base-url"}, err)
	}

	dsnDoc := struct {
		DSN string `config:"dsn"`
	}{}
	if err := reader.Decode("db.sqlite", &dsnDoc); err != nil {
		return configSnapshot{}, hostDecodeError("db.sqlite.dsn", document, []string{"db.sqlite", "dsn"}, err)
	}
	if strings.TrimSpace(dsnDoc.DSN) == "" {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "db.sqlite.dsn",
			Value:  dsnDoc.DSN,
			Detail: "is required and must resolve to " + paths.Database,
		}
	}
	resolvedDSN, err := sqliteDSNPath(dsnDoc.DSN, paths.Root)
	if err != nil {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "db.sqlite.dsn",
			Value:  dsnDoc.DSN,
			Detail: fmt.Sprintf("must resolve to %s: %v", paths.Database, err),
		}
	}
	expectedDatabase := filepath.Clean(paths.Database)
	if !filepath.IsAbs(expectedDatabase) {
		expectedDatabase = filepath.Clean(filepath.Join(paths.Root, expectedDatabase))
	}
	if resolvedDSN != expectedDatabase {
		return configSnapshot{}, &problem.ConfigError{
			Key:    "db.sqlite.dsn",
			Value:  dsnDoc.DSN,
			Detail: "must resolve to " + paths.Database,
		}
	}

	var logDoc speedlog.Config
	if err := reader.Decode("log", &logDoc); err != nil {
		return configSnapshot{}, hostDecodeError("log.outputs", document, []string{"log", "outputs"}, err)
	}
	logsDir := paths.Logs
	if logsDir == "" {
		runtimeDir := paths.Dir
		if runtimeDir == "" {
			runtimeDir = filepath.Join(paths.Root, ".merge-train")
		}
		logsDir = filepath.Join(runtimeDir, "logs")
	}
	if !filepath.IsAbs(logsDir) {
		logsDir = filepath.Join(paths.Root, logsDir)
	}
	logsDir = filepath.Clean(logsDir)
	for i, output := range logDoc.Outputs {
		if output.To != "file" {
			continue
		}
		key := fmt.Sprintf("log.outputs[%d].path", i)
		if strings.TrimSpace(output.Path) == "" {
			return configSnapshot{}, &problem.ConfigError{
				Key:    key,
				Value:  output.Path,
				Detail: "must be inside " + logsDir,
			}
		}
		resolved := output.Path
		if !filepath.IsAbs(resolved) {
			resolved = filepath.Join(paths.Root, resolved)
		}
		resolved = filepath.Clean(resolved)
		if !pathInsideDirectory(logsDir, resolved) {
			return configSnapshot{}, &problem.ConfigError{
				Key:    key,
				Value:  output.Path,
				Detail: "must be inside " + logsDir,
			}
		}
	}

	metricsDoc := struct {
		Metrics bool `config:"metrics"`
	}{Metrics: true}
	if err := reader.Decode("observe", &metricsDoc); err != nil {
		return configSnapshot{}, hostDecodeError("observe.metrics", document, []string{"observe", "metrics"}, err)
	}
	snapshot.ObserveMetrics = metricsDoc.Metrics

	return snapshot, nil
}

func hostDecodeError(key string, document map[string]any, valuePath []string, err error) error {
	value := ""
	if raw, found, _, _ := hostLookupConfigValue(document, valuePath...); found {
		value = formatHostConfigValue(raw)
	}
	return &problem.ConfigError{
		Key:    key,
		Value:  value,
		Detail: err.Error(),
	}
}

func parseRequiredDuration(entry map[string]any, field, key string, minimum time.Duration, mustBeZero bool) (time.Duration, error) {
	raw, present := entry[field]
	if !present || raw == nil {
		detail := "is required and must be a duration greater than 30s"
		if mustBeZero {
			detail = "is required and must be 0s"
		}
		return 0, &problem.ConfigError{Key: key, Value: "", Detail: detail}
	}
	text, ok := raw.(string)
	if !ok {
		return 0, &problem.ConfigError{
			Key:    key,
			Value:  formatHostConfigValue(raw),
			Detail: "must be a duration string with a unit",
		}
	}
	duration, err := time.ParseDuration(text)
	if err != nil || !strings.ContainsFunc(text, unicode.IsLetter) {
		return 0, &problem.ConfigError{
			Key:    key,
			Value:  text,
			Detail: "must be a duration string with a unit",
		}
	}
	if mustBeZero {
		if duration != 0 {
			return 0, &problem.ConfigError{
				Key:    key,
				Value:  text,
				Detail: "must be 0s",
			}
		}
		return 0, nil
	}
	if duration <= minimum {
		return 0, &problem.ConfigError{
			Key:    key,
			Value:  text,
			Detail: "must be greater than 30s",
		}
	}
	return duration, nil
}

func parsePrefixList(entry map[string]any, key string) ([]string, error) {
	raw, present := entry["prefixes"]
	if !present || raw == nil {
		return []string{"/"}, nil
	}
	var prefixes []string
	switch values := raw.(type) {
	case []string:
		prefixes = append([]string(nil), values...)
	case []any:
		prefixes = make([]string, 0, len(values))
		for _, value := range values {
			text, ok := value.(string)
			if !ok {
				return nil, &problem.ConfigError{
					Key:    key,
					Value:  formatHostConfigValue(values),
					Detail: "must be a list of path prefix strings",
				}
			}
			prefixes = append(prefixes, text)
		}
	default:
		return nil, &problem.ConfigError{
			Key:    key,
			Value:  formatHostConfigValue(raw),
			Detail: "must be a list of path prefix strings",
		}
	}
	if len(prefixes) == 0 {
		return nil, &problem.ConfigError{
			Key:    key,
			Value:  formatHostConfigValue(prefixes),
			Detail: "must contain at least one path prefix",
		}
	}
	for i, prefix := range prefixes {
		if reason := endpointPrefixDefect(prefix); reason != "" {
			return nil, &problem.ConfigError{
				Key:    key,
				Value:  formatHostConfigValue(prefixes),
				Detail: fmt.Sprintf("prefix %q %s", prefix, reason),
			}
		}
		for j := 0; j < i; j++ {
			earlier := prefixes[j]
			if earlier == prefix {
				return nil, &problem.ConfigError{
					Key:    key,
					Value:  formatHostConfigValue(prefixes),
					Detail: fmt.Sprintf("prefix %q appears more than once", prefix),
				}
			}
			if earlier != "/" && prefix != "/" && (prefixWithin(prefix, earlier) || prefixWithin(earlier, prefix)) {
				return nil, &problem.ConfigError{
					Key:    key,
					Value:  formatHostConfigValue(prefixes),
					Detail: fmt.Sprintf("prefixes %q and %q overlap", earlier, prefix),
				}
			}
		}
	}
	return prefixes, nil
}

func endpointPrefixDefect(prefix string) string {
	switch {
	case prefix == "":
		return "must not be empty"
	case !strings.HasPrefix(prefix, "/"):
		return "must start with \"/\""
	}
	if prefix == "/" {
		return ""
	}
	if strings.HasSuffix(prefix, "/") {
		return "must not end with \"/\""
	}
	for _, segment := range strings.Split(prefix[1:], "/") {
		switch {
		case segment == "":
			return "must not contain an empty segment"
		case segment == "." || segment == "..":
			return fmt.Sprintf("must not contain the reserved segment %q", segment)
		case strings.HasPrefix(segment, ":") || strings.HasPrefix(segment, "*"):
			return fmt.Sprintf("must not contain the dynamic segment %q", segment)
		}
	}
	if strings.ContainsAny(prefix, "%?#") {
		return "must not contain \"%\", \"?\" or \"#\""
	}
	for _, r := range prefix {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return "must not contain whitespace or control characters"
		}
	}
	return ""
}

func prefixWithin(child, parent string) bool {
	if parent == "/" {
		return false
	}
	return strings.HasPrefix(child, parent+"/")
}

func validateEndpointRouting(endpoints map[string]endpointRouting) error {
	names := sortedConfigKeys(endpoints)
	for i, firstName := range names {
		first := endpoints[firstName]
		for _, secondName := range names[i+1:] {
			second := endpoints[secondName]
			if first.listener != second.listener {
				continue
			}
			for _, firstPrefix := range first.prefixes {
				for _, secondPrefix := range second.prefixes {
					if firstPrefix == secondPrefix {
						return &problem.ConfigError{
							Key:    "http.endpoints." + secondName + ".prefixes",
							Value:  formatHostConfigValue(second.prefixes),
							Detail: fmt.Sprintf("prefix %q conflicts with endpoint %q", secondPrefix, firstName),
						}
					}
					if firstPrefix == "/" || secondPrefix == "/" {
						continue
					}
					if prefixWithin(secondPrefix, firstPrefix) {
						return &problem.ConfigError{
							Key:    "http.endpoints." + secondName + ".prefixes",
							Value:  formatHostConfigValue(second.prefixes),
							Detail: fmt.Sprintf("prefix %q shadows prefix %q of endpoint %q", secondPrefix, firstPrefix, firstName),
						}
					}
					if prefixWithin(firstPrefix, secondPrefix) {
						return &problem.ConfigError{
							Key:    "http.endpoints." + firstName + ".prefixes",
							Value:  formatHostConfigValue(first.prefixes),
							Detail: fmt.Sprintf("prefix %q shadows prefix %q of endpoint %q", firstPrefix, secondPrefix, secondName),
						}
					}
				}
			}
		}
	}
	return nil
}

func ensureEndpointPrefixes(endpoint string, prefixes, required []string) error {
	for _, route := range required {
		if prefixesCoverPath(prefixes, route) {
			continue
		}
		return &problem.ConfigError{
			Key:    "http.endpoints." + endpoint + ".prefixes",
			Value:  formatHostConfigValue(prefixes),
			Detail: "must cover " + route,
		}
	}
	return nil
}

func ensureEndpointRouteOwnership(endpoint, route string, endpoints map[string]endpointRouting) error {
	config := endpoints[endpoint]
	owner, ownerPrefix := endpointRouteOwner(endpoints, config.listener, route)
	if owner == endpoint {
		return nil
	}
	detail := fmt.Sprintf("route %s is not selected by endpoint %q", route, endpoint)
	if owner != "" {
		detail = fmt.Sprintf("route %s is selected by endpoint %q (prefix %q)", route, owner, ownerPrefix)
	}
	return &problem.ConfigError{
		Key:    "http.endpoints." + endpoint + ".prefixes",
		Value:  formatHostConfigValue(config.prefixes),
		Detail: detail,
	}
}

func endpointRouteOwner(endpoints map[string]endpointRouting, listener, path string) (string, string) {
	owner, ownerPrefix, fallback := "", "", ""
	for _, name := range sortedConfigKeys(endpoints) {
		endpoint := endpoints[name]
		if endpoint.listener != listener {
			continue
		}
		for _, prefix := range endpoint.prefixes {
			if prefix == "" {
				continue
			}
			if prefix == "/" {
				fallback = name
				continue
			}
			if path != prefix && !strings.HasPrefix(path, prefix+"/") {
				continue
			}
			if len(prefix) > len(ownerPrefix) {
				owner = name
				ownerPrefix = prefix
			}
		}
	}
	if owner != "" {
		return owner, ownerPrefix
	}
	if fallback != "" {
		return fallback, "/"
	}
	return "", ""
}

func prefixesCoverPath(prefixes []string, path string) bool {
	if path == "" {
		return false
	}
	for _, prefix := range prefixes {
		if prefix == "" {
			continue
		}
		if prefix == "/" {
			return true
		}
		if path == prefix || strings.HasPrefix(path, prefix+"/") {
			return true
		}
	}
	return false
}

func sqliteDSNPath(dsn, root string) (string, error) {
	var name string
	if strings.HasPrefix(dsn, "file:") {
		parsed, err := url.Parse(dsn)
		if err != nil {
			return "", fmt.Errorf("is not a valid SQLite file URI: %w", err)
		}
		if parsed.Host != "" && !strings.EqualFold(parsed.Host, "localhost") {
			return "", fmt.Errorf("names the non-local host %q", parsed.Host)
		}
		if parsed.Opaque != "" {
			decoded, err := url.PathUnescape(parsed.Opaque)
			if err != nil {
				return "", fmt.Errorf("path has an invalid escape: %w", err)
			}
			name = decoded
		} else {
			name = parsed.Path
		}
	} else {
		name = dsn
		if at := strings.IndexByte(name, '?'); at >= 1 {
			name = name[:at]
		}
	}
	if at := strings.IndexByte(name, 0); at >= 0 {
		name = name[:at]
	}
	if name == "" {
		return "", errors.New("names no database file")
	}
	if !filepath.IsAbs(name) {
		name = filepath.Join(root, name)
	}
	return filepath.Clean(name), nil
}

func pathInsideDirectory(base, target string) bool {
	relative, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	if relative == "." {
		return false
	}
	if relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return false
	}
	return !filepath.IsAbs(relative)
}
