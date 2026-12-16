package host

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	yamlv3 "go.yaml.in/yaml/v3"

	speedconfig "github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	yamlformat "github.com/vislake/speed/pkg/config/format/yaml"
	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/merge-train/internal/problem"
)

const projectConfigTemplate = `host:
  backup-keep: __BACKUP_KEEP__
  daemon: __DAEMON__
  mcp-client-name: __MCP_CLIENT_NAME__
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
  owner: __GITHUB_OWNER__
  repo: __GITHUB_REPO__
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

type hostConfigTextFormat int

const (
	hostConfigFormatYAML hostConfigTextFormat = iota
	hostConfigFormatJSON
)

func hostConfigTextFormatForPath(path string) (hostConfigTextFormat, error) {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".yaml", ".yml":
		return hostConfigFormatYAML, nil
	case ".json":
		return hostConfigFormatJSON, nil
	default:
		return 0, fmt.Errorf("unsupported configuration file extension %q", filepath.Ext(path))
	}
}

func renderProjectConfig(port, backupKeep int, daemon, clientName string) []byte {
	return renderProjectConfigWithGitHub(port, backupKeep, daemon, clientName, placeholderGitHubRepository)
}

func renderProjectConfigWithGitHub(port, backupKeep int, daemon, clientName string, repository githubRepository) []byte {
	replacer := strings.NewReplacer(
		"__BACKUP_KEEP__", strconv.Itoa(backupKeep),
		"__DAEMON__", hostYAMLScalarText(daemon),
		"__MCP_CLIENT_NAME__", hostYAMLScalarText(clientName),
		"__PORT__", strconv.Itoa(port),
		"__GITHUB_OWNER__", hostYAMLScalarText(repository.Owner),
		"__GITHUB_REPO__", hostYAMLScalarText(repository.Repo),
	)
	return []byte(replacer.Replace(projectConfigTemplate))
}

func renderProjectConfigForPath(path string, port, backupKeep int, daemon, clientName string, repository githubRepository) ([]byte, error) {
	format, err := hostConfigTextFormatForPath(path)
	if err != nil {
		return nil, err
	}
	rendered := renderProjectConfigWithGitHub(port, backupKeep, daemon, clientName, repository)
	if format == hostConfigFormatYAML {
		return rendered, nil
	}
	var document map[string]any
	if err := yamlv3.Unmarshal(rendered, &document); err != nil {
		return nil, fmt.Errorf("converting project configuration template to JSON: %w", err)
	}
	return encodeHostJSON(document)
}

func encodeHostJSON(document map[string]any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(document); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func hostYAMLScalarText(value string) string {
	encoded, err := yamlv3.Marshal(value)
	if err != nil {
		return value
	}
	return strings.TrimSuffix(string(encoded), "\n")
}

func hostFormatModuleForPath(path string) (core.Module, error) {
	format, err := hostConfigTextFormatForPath(path)
	if err != nil {
		return core.Module{}, err
	}
	if format == hostConfigFormatJSON {
		return jsonformat.Module(), nil
	}
	return yamlformat.Module(), nil
}

func hostFormatForPath(path string) (speedconfig.Format, error) {
	module, err := hostFormatModuleForPath(path)
	if err != nil {
		return nil, err
	}
	return hostFormatFromModule(module)
}

func hostGlobalFormatForPath(path string) (speedconfig.Format, error) {
	if format, err := hostFormatForPath(path); err == nil {
		return format, nil
	}
	return hostFormatFromModule(yamlformat.Module())
}

func hostFormatFromModule(module core.Module) (speedconfig.Format, error) {
	for _, resource := range module.Resources {
		if format, ok := resource.(speedconfig.Format); ok {
			return format, nil
		}
	}
	return nil, errors.New("configuration format resource is unavailable")
}

func formatHostConfigValue(raw any) string {
	switch value := raw.(type) {
	case nil:
		return ""
	case string:
		return value
	case bool:
		return strconv.FormatBool(value)
	case json.Number:
		return value.String()
	default:
		encoded, err := json.Marshal(value)
		if err == nil {
			return string(encoded)
		}
		return fmt.Sprint(value)
	}
}

func parseProjectConfigBytes(data []byte, path string) (map[string]any, error) {
	format, err := hostFormatForPath(path)
	if err != nil {
		return nil, &problem.ConfigError{
			Key:    "config",
			Value:  path,
			Detail: err.Error(),
		}
	}
	document, err := format.Unmarshal(data)
	if err != nil {
		return nil, &problem.ConfigError{
			Key:    "config",
			Value:  path,
			Detail: "project configuration could not be parsed: " + err.Error(),
		}
	}
	return document, nil
}

func hostLookupConfigValue(document map[string]any, path ...string) (value any, found bool, badPath string, badValue any) {
	var current map[string]any = document
	for i, key := range path {
		raw, present := current[key]
		if !present {
			return nil, false, "", nil
		}
		if i == len(path)-1 {
			return raw, true, "", nil
		}
		next, ok := raw.(map[string]any)
		if !ok {
			return nil, false, strings.Join(path[:i+1], "."), raw
		}
		current = next
	}
	return nil, false, "", nil
}

type existingProjectState struct {
	hasAddress    bool
	addressRaw    any
	addressString string
	hasDaemon     bool
	daemon        string
	hasClientName bool
	clientName    string
}

func readExistingProjectState(document map[string]any) (existingProjectState, error) {
	var state existingProjectState
	if raw, found, badPath, badValue := hostLookupConfigValue(document, "host"); badPath != "" {
		return state, &problem.ConfigError{
			Key:    badPath,
			Value:  formatHostConfigValue(badValue),
			Detail: "must be a section holding configuration keys",
		}
	} else if found {
		section, ok := raw.(map[string]any)
		if !ok {
			return state, &problem.ConfigError{
				Key:    "host",
				Value:  formatHostConfigValue(raw),
				Detail: "must be a section holding configuration keys",
			}
		}
		if daemon, present := section["daemon"]; present && daemon != nil {
			value, ok := daemon.(string)
			if !ok {
				return state, &problem.ConfigError{
					Key:    "host.daemon",
					Value:  formatHostConfigValue(daemon),
					Detail: "must be one of none, auto, launchd or systemd",
				}
			}
			state.hasDaemon = true
			state.daemon = value
		}
		if clientName, present := section["mcp-client-name"]; present && clientName != nil {
			value, ok := clientName.(string)
			if !ok {
				return state, &problem.ConfigError{
					Key:    "host.mcp-client-name",
					Value:  formatHostConfigValue(clientName),
					Detail: "must be a string",
				}
			}
			state.hasClientName = true
			state.clientName = value
		}
	}
	if raw, found, badPath, badValue := hostLookupConfigValue(document, "http", "listeners", "loopback", "address"); badPath != "" {
		return state, &problem.ConfigError{
			Key:    badPath,
			Value:  formatHostConfigValue(badValue),
			Detail: "must be a section holding configuration keys",
		}
	} else if found {
		state.hasAddress = true
		state.addressRaw = raw
		if text, ok := raw.(string); ok {
			state.addressString = text
		}
	}
	return state, nil
}

func hostIsPermissionError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, fs.ErrPermission) || errors.Is(err, syscall.EROFS)
}

type hostSetupPermissionError struct {
	operation string
	path      string
	err       error
}

func (e *hostSetupPermissionError) identifier() string { return "setup-permission" }

func (e *hostSetupPermissionError) Error() string {
	return fmt.Sprintf("setup-permission: %s %s: %v", e.operation, e.path, e.err)
}

func (e *hostSetupPermissionError) Unwrap() error { return e.err }

func writeProjectConfigFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		if hostIsPermissionError(err) {
			return &hostSetupPermissionError{operation: "create directory", path: dir, err: err}
		}
		return fmt.Errorf("creating configuration directory %s: %w", dir, err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		if hostIsPermissionError(err) {
			return &hostSetupPermissionError{operation: "write project configuration", path: path, err: err}
		}
		return fmt.Errorf("writing project configuration %s: %w", path, err)
	}
	return nil
}

func ensureProjectConfig(paths runtimePaths, opts setupOptions, global hostGlobalConfig) (int, error) {
	configFormat, formatErr := hostConfigTextFormatForPath(paths.Config)
	if formatErr != nil {
		return 0, &problem.ConfigError{
			Key:    "config",
			Value:  paths.Config,
			Detail: formatErr.Error(),
		}
	}
	data, readErr := os.ReadFile(paths.Config)
	exists := readErr == nil
	if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
		if hostIsPermissionError(readErr) {
			return 0, &hostSetupPermissionError{operation: "read project configuration", path: paths.Config, err: readErr}
		}
		return 0, &problem.ConfigError{
			Key:    "config",
			Value:  paths.Config,
			Detail: "project configuration could not be read: " + readErr.Error(),
		}
	}
	var document map[string]any
	var state existingProjectState
	if exists {
		parsed, err := parseProjectConfigBytes(data, paths.Config)
		if err != nil {
			return 0, err
		}
		document = parsed
		stateValue, err := readExistingProjectState(document)
		if err != nil {
			return 0, err
		}
		state = stateValue
	}

	daemon, err := selectDaemonOption(opts, state, global)
	if err != nil {
		return 0, err
	}
	clientName, err := selectClientNameOption(opts, state, global)
	if err != nil {
		return 0, err
	}
	port, selectedAddress, err := selectProjectPort(paths, opts, global, state, nil)
	if err != nil {
		return 0, err
	}

	if opts.Force || !exists {
		repository := resolveGitHubRepository(paths.Root)
		rendered, err := renderProjectConfigForPath(paths.Config, port, global.BackupKeep, daemon, clientName, repository)
		if err != nil {
			return 0, &problem.ConfigError{
				Key:    "config",
				Value:  paths.Config,
				Detail: "project configuration could not be encoded: " + err.Error(),
			}
		}
		if err := writeProjectConfigFile(paths.Config, rendered); err != nil {
			return 0, err
		}
		return port, nil
	}

	daemonChanged := opts.Daemon != nil && (!state.hasDaemon || state.daemon != daemon)
	clientChanged := opts.ClientName != nil && (!state.hasClientName || state.clientName != clientName)
	addressChanged := false
	if !state.hasAddress {
		addressChanged = true
	} else if opts.Port != nil {
		if !state.hasAddress || state.addressString != selectedAddress {
			addressChanged = true
		}
	}
	if !daemonChanged && !clientChanged && !addressChanged {
		return port, nil
	}
	var encoded []byte
	if configFormat == hostConfigFormatJSON {
		if addressChanged {
			if err := setHostJSONValue(document, []string{"http", "listeners", "loopback", "address"}, selectedAddress); err != nil {
				return 0, hostConfigUpdateError("http.listeners.loopback.address", err)
			}
		}
		if daemonChanged {
			if err := setHostJSONValue(document, []string{"host", "daemon"}, daemon); err != nil {
				return 0, hostConfigUpdateError("host.daemon", err)
			}
		}
		if clientChanged {
			if err := setHostJSONValue(document, []string{"host", "mcp-client-name"}, clientName); err != nil {
				return 0, hostConfigUpdateError("host.mcp-client-name", err)
			}
		}
		encoded, err = encodeHostJSON(document)
	} else {
		documentNode, nodeErr := hostYAMLNode(data)
		if nodeErr != nil {
			return 0, &problem.ConfigError{
				Key:    "config",
				Value:  paths.Config,
				Detail: "project configuration could not be parsed for update: " + nodeErr.Error(),
			}
		}
		if addressChanged {
			if err := setHostYAMLValue(documentNode, []string{"http", "listeners", "loopback", "address"}, selectedAddress); err != nil {
				return 0, hostConfigUpdateError("http.listeners.loopback.address", err)
			}
		}
		if daemonChanged {
			if err := setHostYAMLValue(documentNode, []string{"host", "daemon"}, daemon); err != nil {
				return 0, hostConfigUpdateError("host.daemon", err)
			}
		}
		if clientChanged {
			if err := setHostYAMLValue(documentNode, []string{"host", "mcp-client-name"}, clientName); err != nil {
				return 0, hostConfigUpdateError("host.mcp-client-name", err)
			}
		}
		encoded, err = encodeHostYAML(documentNode)
	}
	if err != nil {
		return 0, &problem.ConfigError{
			Key:    "config",
			Value:  paths.Config,
			Detail: "project configuration could not be encoded: " + err.Error(),
		}
	}
	if err := writeProjectConfigFile(paths.Config, encoded); err != nil {
		return 0, err
	}
	return port, nil
}

func hostConfigUpdateError(key string, err error) error {
	return &problem.ConfigError{
		Key:    key,
		Value:  "",
		Detail: err.Error(),
	}
}

func selectDaemonOption(opts setupOptions, state existingProjectState, global hostGlobalConfig) (string, error) {
	var value string
	switch {
	case opts.Daemon != nil:
		value = *opts.Daemon
	case state.hasDaemon:
		value = state.daemon
	default:
		value = global.Daemon
	}
	if !isSupportedDaemon(value) {
		return "", &problem.ConfigError{
			Key:    "host.daemon",
			Value:  value,
			Detail: "must be one of none, auto, launchd or systemd",
		}
	}
	return value, nil
}

func selectClientNameOption(opts setupOptions, state existingProjectState, global hostGlobalConfig) (string, error) {
	var value string
	switch {
	case opts.ClientName != nil:
		value = *opts.ClientName
	case state.hasClientName:
		value = state.clientName
	default:
		value = global.MCPClientName
	}
	if strings.TrimSpace(value) == "" {
		return "", &problem.ConfigError{
			Key:    "host.mcp-client-name",
			Value:  value,
			Detail: "must be non-empty",
		}
	}
	return value, nil
}

func selectProjectPort(paths runtimePaths, opts setupOptions, global hostGlobalConfig, state existingProjectState, probe loopbackPortProbe) (int, string, error) {
	if opts.Port != nil {
		port := *opts.Port
		if err := probeRequestedPort(port, probe); err != nil {
			return 0, "", err
		}
		return port, "127.0.0.1:" + strconv.Itoa(port), nil
	}
	if state.hasAddress {
		address, ok := state.addressRaw.(string)
		if !ok {
			return 0, "", &problem.ConfigError{
				Key:    "http.listeners.loopback.address",
				Value:  formatHostConfigValue(state.addressRaw),
				Detail: "must be a loopback address with a port",
			}
		}
		_, port, err := parseLoopbackListenAddress(address)
		if err != nil {
			return 0, "", &problem.ConfigError{
				Key:    "http.listeners.loopback.address",
				Value:  address,
				Detail: err.Error(),
			}
		}
		return port, address, nil
	}
	root := paths.Root
	if absolute, err := filepath.Abs(root); err == nil {
		root = absolute
	}
	port, err := allocateLoopbackPort(root, global.PortRange, probe)
	if err != nil {
		return 0, "", err
	}
	return port, "127.0.0.1:" + strconv.Itoa(port), nil
}

func hostYAMLNode(data []byte) (*yamlv3.Node, error) {
	var document yamlv3.Node
	decoder := yamlv3.NewDecoder(bytes.NewReader(data))
	err := decoder.Decode(&document)
	if errors.Is(err, io.EOF) {
		root := &yamlv3.Node{Kind: yamlv3.MappingNode, Tag: "!!map"}
		return &yamlv3.Node{Kind: yamlv3.DocumentNode, Content: []*yamlv3.Node{root}}, nil
	}
	if err != nil {
		return nil, err
	}
	if document.Kind != yamlv3.DocumentNode || len(document.Content) == 0 {
		root := &yamlv3.Node{Kind: yamlv3.MappingNode, Tag: "!!map"}
		return &yamlv3.Node{Kind: yamlv3.DocumentNode, Content: []*yamlv3.Node{root}}, nil
	}
	root := document.Content[0]
	if root.Kind == yamlv3.ScalarNode && root.Tag == "!!null" {
		root.Kind = yamlv3.MappingNode
		root.Tag = "!!map"
		root.Value = ""
	}
	if root.Kind != yamlv3.MappingNode {
		return nil, errors.New("the document top level is not a mapping of keys to values")
	}
	return &document, nil
}

func setHostYAMLValue(document *yamlv3.Node, path []string, value string) error {
	if len(path) == 0 {
		return errors.New("empty configuration path")
	}
	current := document
	if current.Kind == yamlv3.DocumentNode {
		if len(current.Content) == 0 {
			current.Content = []*yamlv3.Node{{Kind: yamlv3.MappingNode, Tag: "!!map"}}
		}
		current = current.Content[0]
	}
	if current.Kind != yamlv3.MappingNode {
		return errors.New("the document top level is not a mapping of keys to values")
	}
	for i, key := range path {
		_, valueNode, found := findHostYAMLMappingEntry(current, key)
		if i == len(path)-1 {
			if !found {
				current.Content = append(current.Content,
					&yamlv3.Node{Kind: yamlv3.ScalarNode, Tag: "!!str", Value: key},
					&yamlv3.Node{Kind: yamlv3.ScalarNode, Tag: "!!str", Value: value},
				)
				return nil
			}
			if valueNode.Kind != yamlv3.ScalarNode {
				return fmt.Errorf("existing value at %s is not a scalar", strings.Join(path[:i+1], "."))
			}
			valueNode.Tag = "!!str"
			valueNode.Value = value
			valueNode.Style = 0
			return nil
		}
		if !found {
			next := &yamlv3.Node{Kind: yamlv3.MappingNode, Tag: "!!map"}
			current.Content = append(current.Content,
				&yamlv3.Node{Kind: yamlv3.ScalarNode, Tag: "!!str", Value: key},
				next,
			)
			current = next
			continue
		}
		if valueNode.Kind == yamlv3.ScalarNode && valueNode.Tag == "!!null" {
			valueNode.Kind = yamlv3.MappingNode
			valueNode.Tag = "!!map"
			valueNode.Value = ""
		}
		if valueNode.Kind != yamlv3.MappingNode {
			return fmt.Errorf("existing value at %s is not a mapping", strings.Join(path[:i+1], "."))
		}
		current = valueNode
	}
	return nil
}

func setHostJSONValue(document map[string]any, path []string, value string) error {
	if len(path) == 0 {
		return errors.New("empty configuration path")
	}
	current := document
	for i, key := range path {
		raw, found := current[key]
		if i == len(path)-1 {
			if found {
				switch raw.(type) {
				case map[string]any, []any:
					return fmt.Errorf("existing value at %s is not a scalar", strings.Join(path[:i+1], "."))
				}
			}
			current[key] = value
			return nil
		}
		if !found || raw == nil {
			next := map[string]any{}
			current[key] = next
			current = next
			continue
		}
		next, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("existing value at %s is not a mapping", strings.Join(path[:i+1], "."))
		}
		current = next
	}
	return nil
}

func findHostYAMLMappingEntry(mapping *yamlv3.Node, key string) (*yamlv3.Node, *yamlv3.Node, bool) {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		keyNode := mapping.Content[i]
		if hostYAMLKeyText(keyNode) == key {
			return keyNode, mapping.Content[i+1], true
		}
	}
	return nil, nil, false
}

func hostYAMLKeyText(node *yamlv3.Node) string {
	for node != nil && node.Kind == yamlv3.AliasNode {
		node = node.Alias
	}
	if node == nil || node.Kind != yamlv3.ScalarNode {
		return ""
	}
	return node.Value
}

func encodeHostYAML(document *yamlv3.Node) ([]byte, error) {
	root := document
	if root.Kind == yamlv3.DocumentNode && len(root.Content) > 0 {
		root = root.Content[0]
	}
	var buffer bytes.Buffer
	encoder := yamlv3.NewEncoder(&buffer)
	encoder.SetIndent(2)
	if err := encoder.Encode(root); err != nil {
		_ = encoder.Close()
		return nil, err
	}
	if err := encoder.Close(); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}
