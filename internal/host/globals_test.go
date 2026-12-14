package host

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/wangzw/merge-train/internal/problem"
)

// TestGlobalConfigReadDefaultsOverridesAndValidation checks missing files use defaults, partial files override, and invalid values fail as config errors.
func TestGlobalConfigReadDefaultsOverridesAndValidation(t *testing.T) {
	t.Run("missing uses defaults", func(t *testing.T) {
		got, err := readGlobalConfig(filepath.Join(t.TempDir(), "missing.yaml"))
		if err != nil {
			t.Fatalf("readGlobalConfig() error = %v", err)
		}
		want := hostGlobalConfig{
			PortRange:         "41000-41999",
			BackupKeep:        5,
			Daemon:            "none",
			MCPClientName:     "merge-train",
			DaemonLabelPrefix: "com.merge-train",
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("readGlobalConfig() = %+v, want %+v", got, want)
		}
	})

	t.Run("partial file overrides", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "global.yaml")
		hostCfgTestWriteFile(t, path, []byte(`host:
  port-range: 42000-42010
  backup-keep: 8
`))
		got, err := readGlobalConfig(path)
		if err != nil {
			t.Fatalf("readGlobalConfig() error = %v", err)
		}
		want := hostGlobalConfig{
			PortRange:         "42000-42010",
			BackupKeep:        8,
			Daemon:            "none",
			MCPClientName:     "merge-train",
			DaemonLabelPrefix: "com.merge-train",
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("partial global config = %+v, want %+v", got, want)
		}

		hostCfgTestWriteFile(t, path, []byte(`host:
  port-range: 42000-42010
  backup-keep: 8
  daemon: systemd
  mcp-client-name: custom-client
  daemon-label-prefix: org.example
`))
		got, err = readGlobalConfig(path)
		if err != nil {
			t.Fatalf("readGlobalConfig() full error = %v", err)
		}
		want = hostGlobalConfig{
			PortRange:         "42000-42010",
			BackupKeep:        8,
			Daemon:            "systemd",
			MCPClientName:     "custom-client",
			DaemonLabelPrefix: "org.example",
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("full global config = %+v, want %+v", got, want)
		}
	})

	cases := []struct {
		name      string
		body      string
		wantKey   string
		wantValue string
	}{
		{name: "malformed yaml", body: "host: [\n", wantKey: "config"},
		{name: "unknown top level", body: "other: {}\n", wantKey: "other", wantValue: "{}"},
		{name: "unknown host key", body: "host:\n  mystery: 1\n", wantKey: "host.mystery", wantValue: "1"},
		{name: "port range missing dash", body: "host:\n  port-range: 41000\n", wantKey: "host.port-range", wantValue: "41000"},
		{name: "port range start zero", body: "host:\n  port-range: 0-10\n", wantKey: "host.port-range", wantValue: "0-10"},
		{name: "port range end too high", body: "host:\n  port-range: 41000-70000\n", wantKey: "host.port-range", wantValue: "41000-70000"},
		{name: "port range reversed", body: "host:\n  port-range: 42000-41000\n", wantKey: "host.port-range", wantValue: "42000-41000"},
		{name: "port range non numeric", body: "host:\n  port-range: a-b\n", wantKey: "host.port-range", wantValue: "a-b"},
		{name: "port range wrong type", body: "host:\n  port-range: 41000\n  daemon: none\n", wantKey: "host.port-range", wantValue: "41000"},
		{name: "backup keep zero", body: "host:\n  backup-keep: 0\n", wantKey: "host.backup-keep", wantValue: "0"},
		{name: "backup keep negative", body: "host:\n  backup-keep: -2\n", wantKey: "host.backup-keep", wantValue: "-2"},
		{name: "backup keep non integer", body: "host:\n  backup-keep: five\n", wantKey: "host.backup-keep", wantValue: "five"},
		{name: "unsupported daemon", body: "host:\n  daemon: upstart\n", wantKey: "host.daemon", wantValue: "upstart"},
		{name: "daemon wrong type", body: "host:\n  daemon: 1\n", wantKey: "host.daemon", wantValue: "1"},
		{name: "client name empty", body: "host:\n  mcp-client-name: \"\"\n", wantKey: "host.mcp-client-name", wantValue: ""},
		{name: "label prefix empty", body: "host:\n  daemon-label-prefix: \"\"\n", wantKey: "host.daemon-label-prefix", wantValue: ""},
		{name: "label prefix whitespace", body: "host:\n  daemon-label-prefix: \"com train\"\n", wantKey: "host.daemon-label-prefix", wantValue: "com train"},
		{name: "label prefix slash", body: "host:\n  daemon-label-prefix: \"com/train\"\n", wantKey: "host.daemon-label-prefix", wantValue: "com/train"},
		{name: "duplicate key", body: "host:\n  daemon: none\n  daemon: auto\n", wantKey: "config"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "global.yaml")
			hostCfgTestWriteFile(t, path, []byte(tc.body))
			_, err := readGlobalConfig(path)
			if err == nil {
				t.Fatalf("readGlobalConfig() error = nil, want config error")
			}
			var configErr *problem.ConfigError
			if !errors.As(err, &configErr) {
				t.Fatalf("readGlobalConfig() error = %T %v, want *problem.ConfigError", err, err)
			}
			if configErr.Key != tc.wantKey {
				t.Errorf("ConfigError.Key = %q, want %q", configErr.Key, tc.wantKey)
			}
			if tc.wantValue != "" && configErr.Value != tc.wantValue {
				t.Errorf("ConfigError.Value = %q, want %q", configErr.Value, tc.wantValue)
			}
			if configErr.Detail == "" {
				t.Errorf("ConfigError.Detail is empty")
			}
		})
	}
}

// TestGlobalConfigReadSelectorPriority checks explicit path beats XDG and XDG beats home, resolving relative paths against cwd.
func TestGlobalConfigReadSelectorPriority(t *testing.T) {
	env := func(values map[string]string) func(string) string {
		return func(key string) string { return values[key] }
	}
	cwd := filepath.Join(string(filepath.Separator), "work", "project")
	home := filepath.Join(string(filepath.Separator), "home", "tester")
	xdg := filepath.Join(string(filepath.Separator), "xdg", "config")

	explicitAbsolute := filepath.Join(string(filepath.Separator), "etc", "merge-train.yaml")
	if got := resolveGlobalConfigPath(env(map[string]string{"MERGE_TRAIN_GLOBAL_CONFIG": explicitAbsolute}), cwd, home, xdg); got != explicitAbsolute {
		t.Errorf("explicit absolute = %q, want %q", got, explicitAbsolute)
	}
	if got := resolveGlobalConfigPath(env(map[string]string{"MERGE_TRAIN_GLOBAL_CONFIG": "configs/global.yaml"}), cwd, home, xdg); got != filepath.Join(cwd, "configs", "global.yaml") {
		t.Errorf("explicit relative = %q, want %q", got, filepath.Join(cwd, "configs", "global.yaml"))
	}
	if got := resolveGlobalConfigPath(env(map[string]string{}), cwd, home, xdg); got != filepath.Join(xdg, "merge-train", "config.yaml") {
		t.Errorf("XDG path = %q, want %q", got, filepath.Join(xdg, "merge-train", "config.yaml"))
	}
	if got := resolveGlobalConfigPath(env(map[string]string{}), cwd, home, ""); got != filepath.Join(home, ".config", "merge-train", "config.yaml") {
		t.Errorf("home path = %q, want %q", got, filepath.Join(home, ".config", "merge-train", "config.yaml"))
	}
	if got := resolveGlobalConfigPath(nil, cwd, home, ""); got != filepath.Join(home, ".config", "merge-train", "config.yaml") {
		t.Errorf("nil env path = %q, want home fallback", got)
	}
}
