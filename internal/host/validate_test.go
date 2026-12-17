package host

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/merge-train/internal/problem"
	"github.com/wangzw/merge-train/internal/testkit/portalloc"
)

func hostTestFreeIPv6Port(t *testing.T) int {
	t.Helper()
	reservation := portalloc.ReserveIPv6ForTest(t)
	if err := reservation.Release(); err != nil {
		t.Fatalf("releasing reserved IPv6 port listener: %v", err)
	}
	return reservation.Port()
}

func hostTestDistinctIPv4Ports(t *testing.T) (int, int) {
	t.Helper()
	first := hostCfgTestFreePort(t)
	second := hostCfgTestFreePort(t)
	for second == first {
		second = hostCfgTestFreePort(t)
	}
	return first, second
}

func hostTestReplaceOnce(t *testing.T, body, old, replacement string) string {
	t.Helper()
	if !strings.Contains(body, old) {
		t.Fatalf("configuration does not contain %q", old)
	}
	return strings.Replace(body, old, replacement, 1)
}

func hostTestAddEndpoint(t *testing.T, body, name, prefix string) string {
	t.Helper()
	anchor := "\nops:\n  endpoint: ops\n"
	insert := "\n    " + name + ":\n      listener: loopback\n      prefixes: [\"" + prefix + "\"]\nops:\n  endpoint: ops\n"
	return hostTestReplaceOnce(t, body, anchor, insert)
}

func hostTestInsertExtraListener(t *testing.T, body string, port int) string {
	t.Helper()
	entry := fmt.Sprintf("    extra:\n      address: 127.0.0.1:%d\n      drain-timeout: 40s\n      write-timeout: 0s\n  endpoints:\n", port)
	return hostTestReplaceOnce(t, body, "  endpoints:\n", entry)
}

func hostValidateTestLoad(t *testing.T, body string, serve bool) (*core.Registry, configSnapshot, runtimePaths, error) {
	t.Helper()
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	hostCfgTestWriteFile(t, paths.Config, []byte(body))
	registry, snapshot, err := loadValidatedConfig(context.Background(), paths, serve)
	return registry, snapshot, paths, err
}

func hostValidateTestDropLine(t *testing.T, body, key string) string {
	t.Helper()
	lines := strings.Split(body, "\n")
	out := make([]string, 0, len(lines))
	dropped := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !dropped && strings.HasPrefix(trimmed, key+":") {
			dropped = true
			continue
		}
		out = append(out, line)
	}
	if !dropped {
		t.Fatalf("key %q not found in YAML document", key)
	}
	return strings.Join(out, "\n")
}

func hostValidateTestSetLine(t *testing.T, body, key, value string) string {
	t.Helper()
	lines := strings.Split(body, "\n")
	replaced := false
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, key+":") {
			indent := line[:len(line)-len(strings.TrimLeft(line, " "))]
			lines[i] = indent + key + ": " + value
			replaced = true
			break
		}
	}
	if !replaced {
		t.Fatalf("key %q not found in YAML document", key)
	}
	return strings.Join(lines, "\n")
}

func hostValidateTestModuleNames(registry *core.Registry) map[string]bool {
	names := make(map[string]bool)
	for _, module := range registry.Modules() {
		names[module.Name] = true
	}
	return names
}

// TestValidateLoadsValidTemplateAndRegistry checks a valid template yields the expected snapshot and registry contents.
func TestValidateLoadsValidTemplateAndRegistry(t *testing.T) {
	port := hostCfgTestFreePort(t)
	body := string(renderProjectConfig(port, 5, "none", "merge-train"))
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	hostCfgTestWriteFile(t, paths.Config, []byte(body))
	registry, snapshot, err := loadValidatedConfig(context.Background(), paths, false)
	if err != nil {
		t.Fatalf("loadValidatedConfig(serve=false) error = %v", err)
	}
	want := configSnapshot{
		Path:           paths.Config,
		ListenAddress:  fmt.Sprintf("127.0.0.1:%d", port),
		MCPPath:        "/mcp/train",
		MCPURL:         fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port),
		BackupKeep:     5,
		Daemon:         "none",
		MCPClientName:  "merge-train",
		ObserveMetrics: true,
	}
	if snapshot != want {
		t.Errorf("snapshot = %+v, want %+v", snapshot, want)
	}
	names := hostValidateTestModuleNames(registry)
	for _, required := range []string{
		"config", "log", "db.sqlite", "http", "mcp", "ops", "host", "train", "observe",
		"observability.otel", "observability.otlp", "observability.stdout",
	} {
		if !names[required] {
			t.Errorf("registry missing module %q", required)
		}
	}
	if names["metrics"] || names["problem"] {
		t.Errorf("registry for setup/migrate includes serve-only modules: %v", names)
	}

	serveRegistry, serveSnapshot, err := loadValidatedConfig(context.Background(), paths, true)
	if err != nil {
		t.Fatalf("loadValidatedConfig(serve=true) error = %v", err)
	}
	if serveSnapshot != want {
		t.Errorf("serve snapshot = %+v, want %+v", serveSnapshot, want)
	}
	serveNames := hostValidateTestModuleNames(serveRegistry)
	for _, required := range []string{"metrics", "problem", "observability.otel", "observability.otlp", "observability.stdout"} {
		if !serveNames[required] {
			t.Errorf("serve registry missing module %q", required)
		}
	}
}

// TestValidateIPv6MCPURL checks an IPv6 loopback listen address yields the bracketed MCP URL.
func TestValidateIPv6MCPURL(t *testing.T) {
	port := hostCfgTestFreePort(t)
	body := hostValidateTestSetLine(t, string(renderProjectConfig(port, 5, "none", "merge-train")), "address", fmt.Sprintf("\"[::1]:%d\"", port))
	_, snapshot, _, err := hostValidateTestLoad(t, body, false)
	if err != nil {
		t.Fatalf("loadValidatedConfig() IPv6 error = %v", err)
	}
	if want := fmt.Sprintf("[::1]:%d", port); snapshot.ListenAddress != want {
		t.Errorf("ListenAddress = %q, want %q", snapshot.ListenAddress, want)
	}
	if want := fmt.Sprintf("http://[::1]:%d/mcp/train", port); snapshot.MCPURL != want {
		t.Errorf("MCPURL = %q, want %q", snapshot.MCPURL, want)
	}
}

// TestValidateFixedKeyErrors covers the host validation error table with key paths and original values.
func TestValidateFixedKeyErrors(t *testing.T) {
	port := hostCfgTestFreePort(t)
	base := string(renderProjectConfig(port, 5, "none", "merge-train"))
	apiBlock := "    api:\n      listener: loopback\n      prefixes: [\"/api\", \"/mcp\"]\n      max-body-bytes: 1048576\n"
	opsBlock := "    ops:\n      listener: loopback\n      prefixes: [\"/health\", \"/ready\", \"/openapi.json\"]\n"
	mcpTrainBlock := "    train:\n      endpoint: api\n      path: /mcp/train\n"

	cases := []struct {
		name              string
		mutate            func(t *testing.T) string
		wantKey           string
		wantValue         string
		wantValueContains string
	}{
		{
			name:      "missing write-timeout",
			mutate:    func(t *testing.T) string { return hostValidateTestDropLine(t, base, "write-timeout") },
			wantKey:   "http.listeners.loopback.write-timeout",
			wantValue: "",
		},
		{
			name: "write-timeout 30s",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "write-timeout", "30s")
			},
			wantKey:   "http.listeners.loopback.write-timeout",
			wantValue: "30s",
		},
		{
			name: "write-timeout unitless number",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "write-timeout", "0")
			},
			wantKey:   "http.listeners.loopback.write-timeout",
			wantValue: "0",
		},
		{
			name: "write-timeout quoted zero",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "write-timeout", "\"0\"")
			},
			wantKey:   "http.listeners.loopback.write-timeout",
			wantValue: "0",
		},
		{
			name: "write-timeout quoted positive zero",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "write-timeout", "\"+0\"")
			},
			wantKey:   "http.listeners.loopback.write-timeout",
			wantValue: "+0",
		},
		{
			name: "write-timeout quoted negative zero",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "write-timeout", "\"-0\"")
			},
			wantKey:   "http.listeners.loopback.write-timeout",
			wantValue: "-0",
		},
		{
			name: "drain-timeout 30s",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "drain-timeout", "30s")
			},
			wantKey:   "http.listeners.loopback.drain-timeout",
			wantValue: "30s",
		},
		{
			name:      "missing drain-timeout",
			mutate:    func(t *testing.T) string { return hostValidateTestDropLine(t, base, "drain-timeout") },
			wantKey:   "http.listeners.loopback.drain-timeout",
			wantValue: "",
		},
		{
			name: "max-result-bytes below lower bound",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "max-result-bytes", "1048575")
			},
			wantKey:   "mcp.max-result-bytes",
			wantValue: "1048575",
		},
		{
			name: "max-event-bytes below lower bound",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "max-event-bytes", "262143")
			},
			wantKey:   "mcp.max-event-bytes",
			wantValue: "262143",
		},
		{
			name: "non-loopback listen address",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "address", fmt.Sprintf("0.0.0.0:%d", port))
			},
			wantKey:   "http.listeners.loopback.address",
			wantValue: fmt.Sprintf("0.0.0.0:%d", port),
		},
		{
			name: "listen port zero",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "address", "127.0.0.1:0")
			},
			wantKey:   "http.listeners.loopback.address",
			wantValue: "127.0.0.1:0",
		},
		{
			name:      "missing listen address",
			mutate:    func(t *testing.T) string { return hostValidateTestDropLine(t, base, "address") },
			wantKey:   "http.listeners.loopback.address",
			wantValue: "",
		},
		{
			name:      "missing api endpoint",
			mutate:    func(t *testing.T) string { return strings.Replace(base, apiBlock, "", 1) },
			wantKey:   "http.endpoints.api",
			wantValue: "",
		},
		{
			name:      "missing ops endpoint",
			mutate:    func(t *testing.T) string { return strings.Replace(base, opsBlock, "", 1) },
			wantKey:   "http.endpoints.ops",
			wantValue: "",
		},
		{
			name: "api endpoint references missing listener",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, "    api:\n      listener: loopback", "    api:\n      listener: missing", 1)
			},
			wantKey:   "http.endpoints.api.listener",
			wantValue: "missing",
		},
		{
			name: "ops endpoint references missing endpoint",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, "  endpoint: ops\n", "  endpoint: missing\n", 1)
			},
			wantKey:   "ops.endpoint",
			wantValue: "missing",
		},
		{
			name:      "missing mcp train server",
			mutate:    func(t *testing.T) string { return strings.Replace(base, mcpTrainBlock, "", 1) },
			wantKey:   "mcp.servers.train",
			wantValue: "",
		},
		{
			name: "mcp train server references missing endpoint",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, "      endpoint: api\n", "      endpoint: missing\n", 1)
			},
			wantKey:   "mcp.servers.train.endpoint",
			wantValue: "missing",
		},
		{
			name: "mcp path outside its endpoint prefixes",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, "/mcp/train", "/other/train", 1)
			},
			wantKey:   "mcp.servers.train.path",
			wantValue: "/other/train",
		},
		{
			name: "mcp path lacks leading slash",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, "/mcp/train", "mcp/train", 1)
			},
			wantKey:   "mcp.servers.train.path",
			wantValue: "mcp/train",
		},
		{
			name: "api prefixes miss mcp",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, "prefixes: [\"/api\", \"/mcp\"]", "prefixes: [\"/api\"]", 1)
			},
			wantKey:   "http.endpoints.api.prefixes",
			wantValue: "[\"/api\"]",
		},
		{
			name: "ops prefixes miss ready",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, "prefixes: [\"/health\", \"/ready\", \"/openapi.json\"]", "prefixes: [\"/health\", \"/openapi.json\"]", 1)
			},
			wantKey:   "http.endpoints.ops.prefixes",
			wantValue: "[\"/health\",\"/openapi.json\"]",
		},
		{
			name: "api prefixes empty element",
			mutate: func(t *testing.T) string {
				return hostTestReplaceOnce(t, base, "prefixes: [\"/api\", \"/mcp\"]", "prefixes: [\"/api\", \"\"]")
			},
			wantKey:   "http.endpoints.api.prefixes",
			wantValue: "[\"/api\",\"\"]",
		},
		{
			name: "api prefixes empty list",
			mutate: func(t *testing.T) string {
				return hostTestReplaceOnce(t, base, "prefixes: [\"/api\", \"/mcp\"]", "prefixes: []")
			},
			wantKey:   "http.endpoints.api.prefixes",
			wantValue: "[]",
		},
		{
			name: "api prefixes duplicate",
			mutate: func(t *testing.T) string {
				return hostTestReplaceOnce(t, base, "prefixes: [\"/api\", \"/mcp\"]", "prefixes: [\"/api\", \"/api\"]")
			},
			wantKey:   "http.endpoints.api.prefixes",
			wantValue: "[\"/api\",\"/api\"]",
		},
		{
			name: "ops endpoint lacks probe prefixes",
			mutate: func(t *testing.T) string {
				return hostTestReplaceOnce(t, base, "  endpoint: ops\n", "  endpoint: api\n")
			},
			wantKey:   "http.endpoints.api.prefixes",
			wantValue: "[\"/api\",\"/mcp\"]",
		},
		{
			name: "duplicate endpoint prefix",
			mutate: func(t *testing.T) string {
				return hostTestAddEndpoint(t, base, "dup", "/api")
			},
			wantKey:   "http.endpoints.dup.prefixes",
			wantValue: "[\"/api\"]",
		},
		{
			name: "shadowing endpoint prefix",
			mutate: func(t *testing.T) string {
				return hostTestAddEndpoint(t, base, "shadow", "/mcp/train")
			},
			wantKey:   "http.endpoints.shadow.prefixes",
			wantValue: "[\"/mcp/train\"]",
		},
		{
			name: "ops route selected by another endpoint",
			mutate: func(t *testing.T) string {
				body := hostTestReplaceOnce(t, base, "prefixes: [\"/health\", \"/ready\", \"/openapi.json\"]", "prefixes: [\"/\"]")
				return hostTestAddEndpoint(t, body, "other", "/health")
			},
			wantKey:   "http.endpoints.ops.prefixes",
			wantValue: "[\"/\"]",
		},
		{
			name: "api route selected by another endpoint",
			mutate: func(t *testing.T) string {
				body := hostTestReplaceOnce(t, base, "prefixes: [\"/api\", \"/mcp\"]", "prefixes: [\"/\"]")
				return hostTestAddEndpoint(t, body, "other", "/api")
			},
			wantKey:   "http.endpoints.api.prefixes",
			wantValue: "[\"/\"]",
		},
		{
			name: "mcp path selected by another endpoint",
			mutate: func(t *testing.T) string {
				body := hostTestReplaceOnce(t, base, "prefixes: [\"/api\", \"/mcp\"]", "prefixes: [\"/\"]")
				return hostTestAddEndpoint(t, body, "shadow", "/mcp/train")
			},
			wantKey:   "mcp.servers.train.path",
			wantValue: "/mcp/train",
		},
		{
			name: "dsn points to another file",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, "file:.merge-train/state.db", "file:.merge-train/other.db", 1)
			},
			wantKey:           "db.sqlite.dsn",
			wantValueContains: "other.db",
		},
		{
			name:      "missing dsn",
			mutate:    func(t *testing.T) string { return hostValidateTestDropLine(t, base, "dsn") },
			wantKey:   "db.sqlite.dsn",
			wantValue: "",
		},
		{
			name: "log output outside logs directory",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, ".merge-train/logs/daemon.log", ".merge-train/tmp/daemon.log", 1)
			},
			wantKey:   "log.outputs[0].path",
			wantValue: ".merge-train/tmp/daemon.log",
		},
		{
			name: "log output escapes project root",
			mutate: func(t *testing.T) string {
				return strings.Replace(base, ".merge-train/logs/daemon.log", "../outside.log", 1)
			},
			wantKey:   "log.outputs[0].path",
			wantValue: "../outside.log",
		},
		{
			name: "backup keep zero",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "backup-keep", "0")
			},
			wantKey:   "host.backup-keep",
			wantValue: "0",
		},
		{
			name: "unsupported daemon",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "daemon", "upstart")
			},
			wantKey:   "host.daemon",
			wantValue: "upstart",
		},
		{
			name: "unknown observability subkey",
			mutate: func(t *testing.T) string {
				return base + "observability:\n  bogus: {}\n"
			},
			wantKey:   "observability.bogus",
			wantValue: "{}",
		},
		{
			name: "observability section not a mapping",
			mutate: func(t *testing.T) string {
				return base + "observability: []\n"
			},
			wantKey:   "observability",
			wantValue: "[]",
		},
		{
			name: "github owner empty",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "owner", "\"\"")
			},
			wantKey:   "github.owner",
			wantValue: "",
		},
		{
			name: "github repo empty",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "repo", "\"\"")
			},
			wantKey:   "github.repo",
			wantValue: "",
		},
		{
			name: "mcp client name empty",
			mutate: func(t *testing.T) string {
				return hostValidateTestSetLine(t, base, "mcp-client-name", "\"\"")
			},
			wantKey:   "host.mcp-client-name",
			wantValue: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := tc.mutate(t)
			_, _, _, err := hostValidateTestLoad(t, body, false)
			if err == nil {
				t.Fatalf("loadValidatedConfig() error = nil, want config error")
			}
			var configErr *problem.ConfigError
			if !errors.As(err, &configErr) {
				t.Fatalf("loadValidatedConfig() error = %T %v, want *problem.ConfigError", err, err)
			}
			if configErr.Key != tc.wantKey {
				t.Errorf("ConfigError.Key = %q, want %q (error: %v)", configErr.Key, tc.wantKey, err)
			}
			if tc.wantValue != "" && configErr.Value != tc.wantValue {
				t.Errorf("ConfigError.Value = %q, want %q (error: %v)", configErr.Value, tc.wantValue, err)
			}
			if tc.wantValue == "" && tc.wantValueContains == "" && configErr.Value != "" {
				t.Errorf("ConfigError.Value = %q, want empty", configErr.Value)
			}
			if tc.wantValueContains != "" && !strings.Contains(configErr.Value, tc.wantValueContains) {
				t.Errorf("ConfigError.Value = %q, want substring %q", configErr.Value, tc.wantValueContains)
			}
			if configErr.Detail == "" {
				t.Errorf("ConfigError.Detail is empty")
			}
		})
	}
}

// TestValidateEndpointPrefixSyntaxAndOverlap checks malformed and overlapping endpoint prefixes fail with the prefix key and a detail.
func TestValidateEndpointPrefixSyntaxAndOverlap(t *testing.T) {
	port := hostCfgTestFreePort(t)
	base := string(renderProjectConfig(port, 5, "none", "merge-train"))
	cases := []struct {
		name     string
		prefixes string
	}{
		{name: "missing leading slash", prefixes: `["/api", "/mcp", "api"]`},
		{name: "trailing slash", prefixes: `["/api", "/mcp", "/extra/"]`},
		{name: "dynamic segment colon", prefixes: `["/api", "/mcp", "/extra/:id"]`},
		{name: "dynamic segment star", prefixes: `["/api", "/mcp", "/extra/*"]`},
		{name: "percent character", prefixes: `["/api", "/mcp", "/extra%2Fpath"]`},
		{name: "question mark character", prefixes: `["/api", "/mcp", "/extra?query=1"]`},
		{name: "hash character", prefixes: `["/api", "/mcp", "/extra#frag"]`},
		{name: "whitespace character", prefixes: `["/api", "/mcp", "/extra path"]`},
		{name: "control character", prefixes: `["/api", "/mcp", "/extra\u0001path"]`},
		{name: "overlapping prefixes", prefixes: `["/api", "/api/v1", "/mcp"]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := hostTestReplaceOnce(t, base, `prefixes: ["/api", "/mcp"]`, "prefixes: "+tc.prefixes)
			_, _, _, err := hostValidateTestLoad(t, body, false)
			if err == nil {
				t.Fatalf("loadValidatedConfig() error = nil, want config error")
			}
			var configErr *problem.ConfigError
			if !errors.As(err, &configErr) {
				t.Fatalf("loadValidatedConfig() error = %T %v, want *problem.ConfigError", err, err)
			}
			if configErr.Key != "http.endpoints.api.prefixes" {
				t.Errorf("ConfigError.Key = %q, want %q (error: %v)", configErr.Key, "http.endpoints.api.prefixes", err)
			}
			if configErr.Detail == "" {
				t.Errorf("ConfigError.Detail is empty")
			}
		})
	}
}

// TestValidateBoundaryValuesPass checks exact lower bounds and valid alternative values are accepted.
func TestValidateBoundaryValuesPass(t *testing.T) {
	port := hostCfgTestFreePort(t)
	base := string(renderProjectConfig(port, 5, "none", "merge-train"))
	body := base
	body = hostValidateTestSetLine(t, body, "backup-keep", "1")
	body = hostValidateTestSetLine(t, body, "drain-timeout", "30001ms")
	body = hostValidateTestSetLine(t, body, "max-event-bytes", "262144")
	body = hostValidateTestSetLine(t, body, "metrics", "false")
	_, snapshot, _, err := hostValidateTestLoad(t, body, false)
	if err != nil {
		t.Fatalf("loadValidatedConfig() boundary values error = %v", err)
	}
	if snapshot.BackupKeep != 1 {
		t.Errorf("BackupKeep = %d, want 1", snapshot.BackupKeep)
	}
	if snapshot.ObserveMetrics {
		t.Errorf("ObserveMetrics = true, want false")
	}

	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	absoluteDSN := "file:" + filepath.Join(paths.Database) + "?_pragma=busy_timeout(5000)"
	absoluteBody := strings.Replace(base, "file:.merge-train/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)", absoluteDSN, 1)
	hostCfgTestWriteFile(t, paths.Config, []byte(absoluteBody))
	if _, _, err := loadValidatedConfig(context.Background(), paths, false); err != nil {
		t.Errorf("absolute state.db DSN error = %v", err)
	}

	logBlock := "log:\n  level: info\n  outputs:\n    - to: file\n      format: json\n      path: .merge-train/logs/daemon.log\n      max-size-mb: 100\n      max-files: 10\n      max-age-days: 30\n"
	optionalDefaultsBody := strings.Replace(base, logBlock, "", 1)
	optionalDefaultsBody = hostValidateTestDropLine(t, optionalDefaultsBody, "base-url")
	if _, _, _, err := hostValidateTestLoad(t, optionalDefaultsBody, false); err != nil {
		t.Errorf("optional log and base-url defaults error = %v", err)
	}
}

// TestValidateObservabilitySelectionAndParticipants checks top-level observability sections select registered module descriptors for Participants.
func TestValidateObservabilitySelectionAndParticipants(t *testing.T) {
	port := hostCfgTestFreePort(t)
	base := string(renderProjectConfig(port, 5, "none", "merge-train"))
	cases := []struct {
		name       string
		observable string
		want       observabilityModules
	}{
		{name: "absent", observable: "", want: observabilityModules{}},
		{name: "otel only", observable: "observability:\n  otel: {}\n", want: observabilityModules{OTel: true}},
		{name: "otlp only", observable: "observability:\n  otlp:\n    endpoint: collector:4317\n", want: observabilityModules{OTel: true, OTLP: true}},
		{name: "stdout only", observable: "observability:\n  stdout: {}\n", want: observabilityModules{OTel: true, Stdout: true}},
		{name: "all backends", observable: "observability:\n  otel: {}\n  otlp:\n    endpoint: collector:4317\n  stdout: {}\n", want: observabilityModules{OTel: true, OTLP: true, Stdout: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := tc.observable + base
			registry, snapshot, _, err := hostValidateTestLoad(t, body, false)
			if err != nil {
				t.Fatalf("loadValidatedConfig() error = %v", err)
			}
			if snapshot.Observability != tc.want {
				t.Errorf("Observability = %+v, want %+v", snapshot.Observability, tc.want)
			}
			var participants []string
			if snapshot.Observability.OTel {
				participants = append(participants, "observability.otel")
			}
			if snapshot.Observability.OTLP {
				participants = append(participants, "observability.otlp")
			}
			if snapshot.Observability.Stdout {
				participants = append(participants, "observability.stdout")
			}
			err = registry.Drive(context.Background(), core.Drive{
				Depth:        core.StagePrepare,
				Participants: participants,
				Action:       func(context.Context, *core.Registry) error { return nil },
			})
			if err != nil {
				t.Fatalf("Drive(StagePrepare) error = %v", err)
			}
			checks := map[string]bool{
				"observability.otel":   snapshot.Observability.OTel,
				"observability.otlp":   snapshot.Observability.OTLP,
				"observability.stdout": snapshot.Observability.Stdout,
			}
			for name, want := range checks {
				if got := registry.Participating(name); got != want {
					t.Errorf("Participating(%q) = %v, want %v", name, got, want)
				}
			}
		})
	}
}

// TestValidateConfigLoadErrors checks missing, malformed, duplicated and unknown-key configurations fail as config errors.
func TestValidateConfigLoadErrors(t *testing.T) {
	cases := []struct {
		name           string
		body           string
		omitConfigFile bool
		wantDetail     string
	}{
		{name: "missing project config", omitConfigFile: true, wantDetail: "setup"},
		{name: "malformed yaml", body: "host: [\n"},
		{name: "unknown top-level key", body: "unknown-section:\n  anything: 1\n"},
		{name: "duplicate top-level key", body: "host:\n  daemon: none\nhost:\n  daemon: auto\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
			if !tc.omitConfigFile {
				hostCfgTestWriteFile(t, paths.Config, []byte(tc.body))
			}
			_, _, err := loadValidatedConfig(context.Background(), paths, false)
			if err == nil {
				t.Fatalf("loadValidatedConfig() error = nil, want config error")
			}
			var configErr *problem.ConfigError
			if !errors.As(err, &configErr) {
				t.Fatalf("loadValidatedConfig() error = %T %v, want *problem.ConfigError", err, err)
			}
			if tc.wantDetail != "" && !strings.Contains(strings.ToLower(err.Error()), tc.wantDetail) {
				t.Errorf("error = %q, want detail containing %q", err.Error(), tc.wantDetail)
			}
		})
	}
	if _, err := os.Stat(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected stat error: %v", err)
	}
}

// TestValidateLogOutputInsideSymlinkIsAcceptedLexically checks lexical containment accepts a file path under a symlink inside logs without resolving it.
func TestValidateLogOutputInsideSymlinkIsAcceptedLexically(t *testing.T) {
	port := hostCfgTestFreePort(t)
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := os.MkdirAll(paths.Logs, 0o755); err != nil {
		t.Fatalf("creating logs dir: %v", err)
	}
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(paths.Logs, "escape")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	body := strings.Replace(string(renderProjectConfig(port, 5, "none", "merge-train")), ".merge-train/logs/daemon.log", ".merge-train/logs/escape/daemon.log", 1)
	hostCfgTestWriteFile(t, paths.Config, []byte(body))
	if _, _, err := loadValidatedConfig(context.Background(), paths, false); err != nil {
		t.Errorf("lexically contained log path through symlink error = %v", err)
	}
}

// TestValidateHTTPEntryUnknownKeys checks unknown keys under listener and endpoint entries fail as config errors in both validation modes.
func TestValidateHTTPEntryUnknownKeys(t *testing.T) {
	port := hostCfgTestFreePort(t)
	base := string(renderProjectConfig(port, 5, "none", "merge-train"))
	cases := []struct {
		name      string
		mutate    func(*testing.T, string) string
		wantKey   string
		wantValue string
	}{
		{
			name: "listener unknown key",
			mutate: func(t *testing.T, body string) string {
				return hostTestReplaceOnce(t, body, "      write-timeout: 0s\n", "      write-timeout: 0s\n      write-timout: 0s\n")
			},
			wantKey:   "http.listeners.loopback.write-timout",
			wantValue: "0s",
		},
		{
			name: "endpoint unknown key",
			mutate: func(t *testing.T, body string) string {
				return hostTestReplaceOnce(t, body, "      max-body-bytes: 1048576\n", "      max-body-bytes: 1048576\n      max-body-byte: 1\n")
			},
			wantKey:   "http.endpoints.api.max-body-byte",
			wantValue: "1",
		},
	}
	for _, tc := range cases {
		for _, serve := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s serve=%t", tc.name, serve), func(t *testing.T) {
				body := tc.mutate(t, base)
				_, _, _, err := hostValidateTestLoad(t, body, serve)
				if err == nil {
					t.Fatalf("loadValidatedConfig(serve=%t) error = nil, want config error", serve)
				}
				var configErr *problem.ConfigError
				if !errors.As(err, &configErr) {
					t.Fatalf("loadValidatedConfig(serve=%t) error = %T %v, want *problem.ConfigError", serve, err, err)
				}
				if configErr.Key != tc.wantKey {
					t.Errorf("ConfigError.Key = %q, want %q (error: %v)", configErr.Key, tc.wantKey, err)
				}
				if configErr.Value != tc.wantValue {
					t.Errorf("ConfigError.Value = %q, want %q", configErr.Value, tc.wantValue)
				}
				if configErr.Detail == "" {
					t.Errorf("ConfigError.Detail is empty")
				}
			})
		}
	}
}

// TestValidatePrefixesCoverPathEmptyPrefix checks an empty prefix never matches a path.
func TestValidatePrefixesCoverPathEmptyPrefix(t *testing.T) {
	cases := []struct {
		name     string
		prefixes []string
		path     string
		want     bool
	}{
		{"empty only", []string{""}, "/api", false},
		{"empty and matching", []string{"", "/api"}, "/api", true},
		{"root", []string{"/"}, "/api", true},
		{"exact", []string{"/api"}, "/api", true},
		{"child", []string{"/api"}, "/api/v1", true},
		{"segment boundary", []string{"/api"}, "/apifoo", false},
		{"unrelated", []string{"/api"}, "/", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := prefixesCoverPath(tc.prefixes, tc.path); got != tc.want {
				t.Errorf("prefixesCoverPath(%v, %q) = %v, want %v", tc.prefixes, tc.path, got, tc.want)
			}
		})
	}
}

// TestValidateConfigPathEscaping checks project config paths containing URI delimiters load through config.Load.
func TestValidateConfigPathEscaping(t *testing.T) {
	port := hostCfgTestFreePort(t)
	root := filepath.Join(t.TempDir(), "project #1%2?3")
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config #4%5?6.yaml"))
	hostCfgTestWriteFile(t, paths.Config, renderProjectConfig(port, 5, "none", "merge-train"))
	_, snapshot, err := loadValidatedConfig(context.Background(), paths, false)
	if err != nil {
		t.Fatalf("loadValidatedConfig() escaped path error = %v", err)
	}
	if snapshot.Path != paths.Config {
		t.Errorf("snapshot.Path = %q, want %q", snapshot.Path, paths.Config)
	}
	if want := fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port); snapshot.MCPURL != want {
		t.Errorf("MCPURL = %q, want %q", snapshot.MCPURL, want)
	}
}

// TestValidateCustomMCPPathIPv6 checks a non-default MCP path and IPv6 loopback address produce the snapshot path and bracketed URL.
func TestValidateCustomMCPPathIPv6(t *testing.T) {
	port := hostTestFreeIPv6Port(t)
	body := string(renderProjectConfig(port, 5, "none", "merge-train"))
	body = hostValidateTestSetLine(t, body, "address", fmt.Sprintf("\"[::1]:%d\"", port))
	body = hostTestReplaceOnce(t, body, "/mcp/train", "/mcp/stream")
	for _, serve := range []bool{false, true} {
		_, snapshot, _, err := hostValidateTestLoad(t, body, serve)
		if err != nil {
			t.Fatalf("loadValidatedConfig(serve=%t) IPv6 custom path error = %v", serve, err)
		}
		if want := fmt.Sprintf("[::1]:%d", port); snapshot.ListenAddress != want {
			t.Errorf("ListenAddress = %q, want %q", snapshot.ListenAddress, want)
		}
		if snapshot.MCPPath != "/mcp/stream" {
			t.Errorf("MCPPath = %q, want /mcp/stream", snapshot.MCPPath)
		}
		if want := fmt.Sprintf("http://[::1]:%d/mcp/stream", port); snapshot.MCPURL != want {
			t.Errorf("MCPURL = %q, want %q", snapshot.MCPURL, want)
		}
	}
}

// TestValidateExtraListenerMCPURL checks MCPURL is derived from the listener referenced by the MCP endpoint.
func TestValidateExtraListenerMCPURL(t *testing.T) {
	loopbackPort, extraPort := hostTestDistinctIPv4Ports(t)
	body := string(renderProjectConfig(loopbackPort, 5, "none", "merge-train"))
	body = hostTestInsertExtraListener(t, body, extraPort)
	body = hostTestReplaceOnce(t, body, "    api:\n      listener: loopback\n", "    api:\n      listener: extra\n")
	for _, serve := range []bool{false, true} {
		_, snapshot, _, err := hostValidateTestLoad(t, body, serve)
		if err != nil {
			t.Fatalf("loadValidatedConfig(serve=%t) extra listener error = %v", serve, err)
		}
		if want := fmt.Sprintf("http://127.0.0.1:%d/mcp/train", extraPort); snapshot.MCPURL != want {
			t.Errorf("MCPURL = %q, want %q", snapshot.MCPURL, want)
		}
	}
}
