package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	yamlv3 "go.yaml.in/yaml/v3"

	speedconfig "github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/merge-train/internal/problem"
)

func hostCfgTestWriteFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating parent of %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

func hostCfgTestReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return data
}

func hostCfgTestPaths(root, configPath string) runtimePaths {
	dir := filepath.Join(root, ".merge-train")
	return runtimePaths{
		Root:     root,
		Dir:      dir,
		Config:   configPath,
		Database: filepath.Join(dir, "state.db"),
		Logs:     filepath.Join(dir, "logs"),
		MCP:      filepath.Join(root, ".mcp.json"),
	}
}

func hostCfgTestIntPtr(value int) *int { return &value }

func hostCfgTestStringPtr(value string) *string { return &value }

func hostCfgTestFreePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving an ephemeral port: %v", err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func hostCfgTestOccupiedPort(t *testing.T) (int, net.Listener) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupying an ephemeral port: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener.Addr().(*net.TCPAddr).Port, listener
}

func hostCfgTestGolden(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "config-template.yaml"))
	if err != nil {
		t.Fatalf("reading template golden: %v", err)
	}
	return data
}

type hostCfgTestTemplate struct {
	Host struct {
		BackupKeep    int    `yaml:"backup-keep"`
		Daemon        string `yaml:"daemon"`
		MCPClientName string `yaml:"mcp-client-name"`
	} `yaml:"host"`
	Log struct {
		Level   string `yaml:"level"`
		Outputs []struct {
			To         string `yaml:"to"`
			Format     string `yaml:"format"`
			Path       string `yaml:"path"`
			MaxSizeMB  int    `yaml:"max-size-mb"`
			MaxFiles   int    `yaml:"max-files"`
			MaxAgeDays int    `yaml:"max-age-days"`
		} `yaml:"outputs"`
	} `yaml:"log"`
	HTTP struct {
		Listeners map[string]struct {
			Address      string `yaml:"address"`
			DrainTimeout string `yaml:"drain-timeout"`
			WriteTimeout string `yaml:"write-timeout"`
		} `yaml:"listeners"`
		Endpoints map[string]struct {
			Listener     string   `yaml:"listener"`
			Prefixes     []string `yaml:"prefixes"`
			MaxBodyBytes int      `yaml:"max-body-bytes"`
		} `yaml:"endpoints"`
	} `yaml:"http"`
	Ops struct {
		Endpoint string `yaml:"endpoint"`
	} `yaml:"ops"`
	MCP struct {
		MaxResultBytes int `yaml:"max-result-bytes"`
		MaxEventBytes  int `yaml:"max-event-bytes"`
		Servers        map[string]struct {
			Endpoint string `yaml:"endpoint"`
			Path     string `yaml:"path"`
		} `yaml:"servers"`
	} `yaml:"mcp"`
	DB struct {
		DSN string `yaml:"dsn"`
	} `yaml:"db.sqlite"`
	GitHub struct {
		Owner   string `yaml:"owner"`
		Repo    string `yaml:"repo"`
		BaseURL string `yaml:"base-url"`
	} `yaml:"github"`
	Observe struct {
		TrainEndpoint  string `yaml:"train-endpoint"`
		PageSize       int    `yaml:"page-size"`
		ReportWindow   string `yaml:"report-window"`
		Metrics        bool   `yaml:"metrics"`
		MetricsTimeout string `yaml:"metrics-timeout"`
	} `yaml:"observe"`
	Train struct {
		DefaultTarget  string   `yaml:"default-target"`
		AllowedTargets []string `yaml:"allowed-targets"`
		TrainCapacity  int      `yaml:"train-capacity"`
		PollInterval   string   `yaml:"poll-interval"`
		FailureTimeout string   `yaml:"failure-timeout"`
	} `yaml:"train"`
}

func hostCfgTestExpectedTemplate(port int) hostCfgTestTemplate {
	var want hostCfgTestTemplate
	want.Host.BackupKeep = 5
	want.Host.Daemon = "none"
	want.Host.MCPClientName = "merge-train"
	want.Log.Level = "info"
	want.Log.Outputs = []struct {
		To         string `yaml:"to"`
		Format     string `yaml:"format"`
		Path       string `yaml:"path"`
		MaxSizeMB  int    `yaml:"max-size-mb"`
		MaxFiles   int    `yaml:"max-files"`
		MaxAgeDays int    `yaml:"max-age-days"`
	}{{To: "file", Format: "json", Path: ".merge-train/logs/daemon.log", MaxSizeMB: 100, MaxFiles: 10, MaxAgeDays: 30}}
	want.HTTP.Listeners = map[string]struct {
		Address      string `yaml:"address"`
		DrainTimeout string `yaml:"drain-timeout"`
		WriteTimeout string `yaml:"write-timeout"`
	}{
		"loopback": {
			Address:      fmt.Sprintf("127.0.0.1:%d", port),
			DrainTimeout: "40s",
			WriteTimeout: "0s",
		},
	}
	want.HTTP.Endpoints = map[string]struct {
		Listener     string   `yaml:"listener"`
		Prefixes     []string `yaml:"prefixes"`
		MaxBodyBytes int      `yaml:"max-body-bytes"`
	}{
		"api": {Listener: "loopback", Prefixes: []string{"/api", "/mcp"}, MaxBodyBytes: 1048576},
		"ops": {Listener: "loopback", Prefixes: []string{"/health", "/ready", "/openapi.json"}},
	}
	want.Ops.Endpoint = "ops"
	want.MCP.MaxResultBytes = 1048576
	want.MCP.MaxEventBytes = 1048576
	want.MCP.Servers = map[string]struct {
		Endpoint string `yaml:"endpoint"`
		Path     string `yaml:"path"`
	}{"train": {Endpoint: "api", Path: "/mcp/train"}}
	want.DB.DSN = "file:.merge-train/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	want.GitHub.Owner = "example"
	want.GitHub.Repo = "project"
	want.GitHub.BaseURL = "https://api.github.com"
	want.Observe.TrainEndpoint = "api"
	want.Observe.PageSize = 200
	want.Observe.ReportWindow = "24h"
	want.Observe.Metrics = true
	want.Observe.MetricsTimeout = "2s"
	want.Train.DefaultTarget = "main"
	want.Train.AllowedTargets = []string{"main"}
	want.Train.TrainCapacity = 8
	want.Train.PollInterval = "20s"
	want.Train.FailureTimeout = "30m"
	return want
}

// TestConfigModuleDeclaresSchemaOnlyHostNamespace checks Module is schema-only with the three documented keys and defaults.
func TestConfigModuleDeclaresSchemaOnlyHostNamespace(t *testing.T) {
	module := Module()
	if module.Name != "host" {
		t.Errorf("Module().Name = %q, want host", module.Name)
	}
	if len(module.Requires) != 0 || len(module.Provides) != 0 {
		t.Errorf("host module must not declare requirements or provisions")
	}
	if module.Prepare != nil || module.New != nil || module.Migrate != nil || module.Init != nil || module.Start != nil || module.Serve != nil || module.Stop != nil || module.Close != nil {
		t.Errorf("host module must not declare lifecycle callbacks")
	}
	if len(module.Resources) != 1 {
		t.Fatalf("host module resources = %d, want 1", len(module.Resources))
	}
	schema, ok := module.Resources[0].(speedconfig.Schema)
	if !ok {
		t.Fatalf("host resource type = %T, want speedconfig.Schema", module.Resources[0])
	}
	if schema.Namespace != "host" {
		t.Errorf("schema namespace = %q, want host", schema.Namespace)
	}
	if len(schema.Mounts) != 1 {
		t.Fatalf("schema mounts = %d, want 1", len(schema.Mounts))
	}
	prototype, ok := schema.Mounts[0].Value.(*hostConfig)
	if !ok {
		t.Fatalf("schema prototype type = %T, want *hostConfig", schema.Mounts[0].Value)
	}
	if *prototype != (hostConfig{BackupKeep: 5, Daemon: "none", MCPClientName: "merge-train"}) {
		t.Errorf("schema defaults = %+v", *prototype)
	}
	for _, key := range []string{"backup-keep", "daemon", "mcp-client-name"} {
		item, found := schema.Items[key]
		if !found {
			t.Errorf("schema missing item %q", key)
			continue
		}
		if item.Origins != speedconfig.OriginPrimary {
			t.Errorf("schema item %q origins = %v, want primary only", key, item.Origins)
		}
	}
}

// TestConfigTemplateRenderMatchesGoldenAndDesignDefaults checks the rendered template matches the golden bytes and decodes to the documented values.
func TestConfigTemplateRenderMatchesGoldenAndDesignDefaults(t *testing.T) {
	golden := hostCfgTestGolden(t)
	rendered := renderProjectConfig(41731, 5, "none", "merge-train")
	if !bytes.Equal(rendered, golden) {
		t.Fatalf("rendered template differs from golden:\n%s", rendered)
	}

	otherPort := hostCfgTestFreePort(t)
	forWant := strings.Replace(string(golden), "41731", fmt.Sprintf("%d", otherPort), 1)
	otherRendered := renderProjectConfig(otherPort, 5, "none", "merge-train")
	if string(otherRendered) != forWant {
		t.Errorf("rendered port substitution differs from golden substitution")
	}
	if got := renderProjectConfig(otherPort, 1, "systemd", "custom"); string(got) != strings.NewReplacer(
		"backup-keep: 5", "backup-keep: 1",
		"daemon: none", "daemon: systemd",
		"mcp-client-name: merge-train", "mcp-client-name: custom",
		"41731", fmt.Sprintf("%d", otherPort),
	).Replace(string(golden)) {
		t.Errorf("rendered custom values do not replace only the configured fields")
	}

	decoder := yamlv3.NewDecoder(bytes.NewReader(rendered))
	decoder.KnownFields(true)
	var got hostCfgTestTemplate
	if err := decoder.Decode(&got); err != nil {
		t.Fatalf("decoding rendered template with known fields: %v", err)
	}
	want := hostCfgTestExpectedTemplate(41731)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("parsed template = %+v, want %+v", got, want)
	}
}

// TestRemoteParseGitHubURLs checks supported GitHub remote URLs extract owner and repo while unsupported or unsafe forms are rejected.
func TestRemoteParseGitHubURLs(t *testing.T) {
	accepted := []struct {
		name  string
		raw   string
		owner string
		repo  string
	}{
		{"https", "https://github.com/acme/widget", "acme", "widget"},
		{"http", "http://github.com/acme/widget", "acme", "widget"},
		{"https git suffix", "https://github.com/acme/widget.git", "acme", "widget"},
		{"https trailing slash", "https://github.com/acme/widget/", "acme", "widget"},
		{"https git suffix trailing slash", "https://github.com/acme/widget.git/", "acme", "widget"},
		{"https leading slash", "https://github.com//acme/widget", "acme", "widget"},
		{"https uppercase host and scheme", "HTTPS://GitHub.COM/Acme/Widget", "Acme", "Widget"},
		{"https userinfo credentials", "https://x-access-token:secret-token@github.com/Acme/Widget.git", "Acme", "Widget"},
		{"ssh without user", "ssh://github.com/acme/widget", "acme", "widget"},
		{"ssh with user", "ssh://git@github.com/acme/widget.git", "acme", "widget"},
		{"ssh with port", "ssh://git@github.com:2222/acme/widget", "acme", "widget"},
		{"ssh uppercase host", "ssh://git@GITHUB.COM/acme/widget.git/", "acme", "widget"},
		{"git scheme", "git://github.com/acme/widget.git", "acme", "widget"},
		{"scp with user", "git@github.com:acme/widget.git", "acme", "widget"},
		{"scp without user", "github.com:acme/widget", "acme", "widget"},
		{"scp normalized slashes", "git@github.com:/acme/widget/", "acme", "widget"},
		{"scp uppercase host", "git@GITHUB.COM:Acme/Widget.git", "Acme", "Widget"},
		{"repository punctuation", "https://github.com/Acme-Org/my_repo.name", "Acme-Org", "my_repo.name"},
		{"percent encoded scalar", "https://github.com/%23owner/true", "#owner", "true"},
		{"percent encoded dot", "https://github.com/acme/repo%2Ename", "acme", "repo.name"},
	}
	for _, c := range accepted {
		t.Run("accept/"+c.name, func(t *testing.T) {
			got, ok := parseGitHubRemoteURL(c.raw)
			if !ok {
				t.Fatalf("parseGitHubRemoteURL(%q) rejected, want %s/%s", c.raw, c.owner, c.repo)
			}
			want := githubRepository{Owner: c.owner, Repo: c.repo}
			if got != want {
				t.Errorf("parseGitHubRemoteURL(%q) = %+v, want %+v", c.raw, got, want)
			}
		})
	}

	rejected := []struct {
		name string
		raw  string
	}{
		{"empty", ""},
		{"whitespace only", " "},
		{"leading space", " https://github.com/acme/widget"},
		{"trailing newline", "https://github.com/acme/widget\n"},
		{"path space", "https://github.com/acme/widget one"},
		{"unicode space", "https://github.com/acme/wi dget"},
		{"encoded space", "https://github.com/acme/widget%20one"},
		{"encoded control", "https://github.com/acme/widget%00"},
		{"encoded newline", "https://github.com/acme/widget%0A"},
		{"invalid utf8", "https://github.com/acme/widget\xff"},
		{"non github host", "https://gitlab.com/acme/widget"},
		{"github host suffix", "https://github.com.evil/acme/widget"},
		{"github subdomain", "https://api.github.com/acme/widget"},
		{"userinfo host trick", "https://github.com@evil.com/acme/widget"},
		{"unknown scheme", "ftp://github.com/acme/widget"},
		{"file scheme", "file://github.com/acme/widget"},
		{"relative path", "github.com/acme/widget"},
		{"missing scheme slashes", "https:github.com/acme/widget"},
		{"https explicit port", "https://github.com:443/acme/widget"},
		{"https empty port", "https://github.com:/acme/widget"},
		{"ssh empty port", "ssh://git@github.com:/acme/widget"},
		{"ssh nonnumeric port", "ssh://git@github.com:abc/acme/widget"},
		{"ssh zero port", "ssh://git@github.com:0/acme/widget"},
		{"ssh large port", "ssh://git@github.com:65536/acme/widget"},
		{"git userinfo", "git://git@github.com/acme/widget"},
		{"missing host slash", "https:///github.com/acme/widget"},
		{"malformed brackets", "https://[::1/acme/widget"},
		{"malformed escape", "https://github.com/acme/widget%zz"},
		{"missing owner", "https://github.com/widget"},
		{"missing repo", "https://github.com/acme"},
		{"empty path", "https://github.com/"},
		{"empty segment", "https://github.com/acme//widget"},
		{"extra segment", "https://github.com/acme/widget/extra"},
		{"extra after git suffix", "https://github.com/acme/widget.git/extra"},
		{"dot owner", "https://github.com/./widget"},
		{"dot repo", "https://github.com/acme/."},
		{"dotdot segment", "https://github.com/acme/.."},
		{"encoded dotdot", "https://github.com/acme/%2e%2e/widget"},
		{"encoded slash", "https://github.com/acme%2Fwidget"},
		{"only git suffix repo", "https://github.com/acme/.git"},
		{"query", "https://github.com/acme/widget?ref=main"},
		{"empty query", "https://github.com/acme/widget?"},
		{"fragment", "https://github.com/acme/widget#readme"},
		{"empty fragment", "https://github.com/acme/widget#"},
		{"scp missing path", "git@github.com:"},
		{"scp missing owner", "git@github.com:widget"},
		{"scp missing repo", "git@github.com:acme/"},
		{"scp empty segment", "git@github.com:acme//widget"},
		{"scp extra segment", "git@github.com:acme/widget/extra"},
		{"scp dot segment", "git@github.com:acme/."},
		{"scp dotdot segment", "git@github.com:../widget"},
		{"scp non github host", "git@gitlab.com:acme/widget"},
		{"scp empty user", "@github.com:acme/widget"},
		{"scp multiple at", "a@b@github.com:acme/widget"},
		{"scp port in path", "git@github.com:22/acme/widget"},
		{"scp whitespace", "git@github.com:acme/widget name"},
		{"scp query", "git@github.com:acme/widget?ref=main"},
		{"scp fragment", "git@github.com:acme/widget#readme"},
	}
	for _, c := range rejected {
		t.Run("reject/"+c.name, func(t *testing.T) {
			got, ok := parseGitHubRemoteURL(c.raw)
			if ok {
				t.Fatalf("parseGitHubRemoteURL(%q) = %+v, want rejection", c.raw, got)
			}
		})
	}
}

// TestOriginRemoteReadUsesOnlyLocalGitConfig checks origin lookup ignores global git configuration and falls back when git fails.
func TestOriginRemoteReadUsesOnlyLocalGitConfig(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	globalConfig := filepath.Join(home, ".gitconfig")
	hostCfgTestWriteFile(t, globalConfig, []byte("[remote \"origin\"]\n\turl = https://github.com/Global/Evil.git\n"))

	noOrigin := projectTestRepo(t)
	if got := readOriginRemoteURL(noOrigin); got != "" {
		t.Errorf("readOriginRemoteURL() with only global origin = %q, want empty", got)
	}
	if got := resolveGitHubRepository(noOrigin); got != placeholderGitHubRepository {
		t.Errorf("resolveGitHubRepository() with only global origin = %+v, want placeholders", got)
	}

	local := hostCfgTestGitRepoWithOrigin(t, "git@github.com:Local/Repo.git")
	if err := os.WriteFile(globalConfig, []byte("[\n"), 0o644); err != nil {
		t.Fatalf("writing malformed global git config: %v", err)
	}
	if got := resolveGitHubRepository(local); got != (githubRepository{Owner: "Local", Repo: "Repo"}) {
		t.Errorf("resolveGitHubRepository() local origin = %+v, want Local/Repo", got)
	}

	missingGit := hostCfgTestGitRepoWithOrigin(t, "https://github.com/Missing/Git.git")
	t.Setenv("PATH", "")
	if got := readOriginRemoteURL(missingGit); got != "" {
		t.Errorf("readOriginRemoteURL() without git command = %q, want empty", got)
	}
	if got := resolveGitHubRepository(missingGit); got != placeholderGitHubRepository {
		t.Errorf("resolveGitHubRepository() without git command = %+v, want placeholders", got)
	}
}

// TestConfigTemplateEncodesGitHubIdentifiersSafely checks derived owner and repo stay quoted scalar values without altering other configuration keys.
func TestConfigTemplateEncodesGitHubIdentifiersSafely(t *testing.T) {
	repository, ok := parseGitHubRemoteURL("https://github.com/%23owner/true")
	if !ok {
		t.Fatal("parseGitHubRemoteURL() rejected scalar fixture")
	}
	yamlData := renderProjectConfigWithGitHub(41731, 5, "none", "merge-train", repository)
	yamlDocument := hostCfgTestYAMLDocument(t, yamlData)
	want := hostCfgTestYAMLDocument(t, renderProjectConfig(41731, 5, "none", "merge-train"))
	githubSection := hostCfgTestConfigMap(t, want, "github")
	githubSection["owner"] = "#owner"
	githubSection["repo"] = "true"
	if !reflect.DeepEqual(yamlDocument, want) {
		t.Errorf("rendered YAML document = %#v, want %#v", yamlDocument, want)
	}
	if got, wantLines := strings.Count(string(yamlData), "\n"), strings.Count(string(renderProjectConfig(41731, 5, "none", "merge-train")), "\n"); got != wantLines {
		t.Errorf("rendered YAML line count = %d, want %d", got, wantLines)
	}

	jsonData, err := renderProjectConfigForPath("config.json", 41731, 5, "none", "merge-train", repository)
	if err != nil {
		t.Fatalf("renderProjectConfigForPath() JSON error = %v", err)
	}
	jsonDocument, err := parseProjectConfigBytes(jsonData, "config.json")
	if err != nil {
		t.Fatalf("parseProjectConfigBytes() JSON error = %v", err)
	}
	if !reflect.DeepEqual(jsonDocument, want) {
		t.Errorf("rendered JSON document = %#v, want %#v", jsonDocument, want)
	}
}

// TestOriginRemoteReadSelectsFirstFetchURL checks multiple origin URLs use the first fetch URL rather than the last configured value.
func TestOriginRemoteReadSelectsFirstFetchURL(t *testing.T) {
	cases := []struct {
		name     string
		urls     []string
		wantURL  string
		wantRepo githubRepository
	}{
		{
			name:     "first github second non-github",
			urls:     []string{"https://github.com/First/Good.git", "https://gitlab.com/Second/Bad.git"},
			wantURL:  "https://github.com/First/Good.git",
			wantRepo: githubRepository{Owner: "First", Repo: "Good"},
		},
		{
			name:     "two github urls",
			urls:     []string{"https://github.com/First/One.git", "https://github.com/Second/Two.git"},
			wantURL:  "https://github.com/First/One.git",
			wantRepo: githubRepository{Owner: "First", Repo: "One"},
		},
		{
			name:     "first non-github second github",
			urls:     []string{"https://gitlab.com/First/Bad.git", "https://github.com/Second/Two.git"},
			wantURL:  "https://gitlab.com/First/Bad.git",
			wantRepo: placeholderGitHubRepository,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := hostCfgTestGitRepoWithOrigin(t, c.urls[0])
			for _, remoteURL := range c.urls[1:] {
				projectTestGit(t, root, "config", "--add", "remote.origin.url", remoteURL)
			}
			if got := readOriginRemoteURL(root); got != c.wantURL {
				t.Errorf("readOriginRemoteURL() = %q, want %q", got, c.wantURL)
			}
			if got := resolveGitHubRepository(root); got != c.wantRepo {
				t.Errorf("resolveGitHubRepository() = %+v, want %+v", got, c.wantRepo)
			}
		})
	}
}

// TestOriginRemoteReadRejectsTrailingValueWhitespace checks URL values ending in newline or space are rejected instead of trimmed.
func TestOriginRemoteReadRejectsTrailingValueWhitespace(t *testing.T) {
	cases := []struct {
		name   string
		origin string
		want   string
	}{
		{"trailing newline", "https://github.com/Acme/Widget\n", "https://github.com/Acme/Widget\n"},
		{"trailing space", "https://github.com/Acme/Widget ", "https://github.com/Acme/Widget "},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := hostCfgTestGitRepoWithOrigin(t, c.origin)
			if got := readOriginRemoteURL(root); got != c.want {
				t.Errorf("readOriginRemoteURL() = %q, want %q", got, c.want)
			}
			if got := resolveGitHubRepository(root); got != placeholderGitHubRepository {
				t.Errorf("resolveGitHubRepository() = %+v, want placeholders", got)
			}
		})
	}
}

// TestOriginRemoteReadUsesWorktreeConfig checks a linked worktree with extensions.worktreeConfig reads origin from its own worktree config.
func TestOriginRemoteReadUsesWorktreeConfig(t *testing.T) {
	main := projectTestRepo(t)
	projectTestGit(t, main, "config", "user.email", "test@example.com")
	projectTestGit(t, main, "config", "user.name", "Test")
	projectTestGit(t, main, "commit", "--allow-empty", "-m", "init")
	projectTestGit(t, main, "config", "extensions.worktreeConfig", "true")
	linked := filepath.Join(t.TempDir(), "linked")
	projectTestGit(t, main, "worktree", "add", "-q", linked, "-b", "linked-worktree")
	projectTestGit(t, linked, "config", "--worktree", "remote.origin.url", "https://github.com/Worktree/Only.git")

	if got := readOriginRemoteURL(linked); got != "https://github.com/Worktree/Only.git" {
		t.Errorf("readOriginRemoteURL() = %q, want worktree origin URL", got)
	}
	if got := resolveGitHubRepository(linked); got != (githubRepository{Owner: "Worktree", Repo: "Only"}) {
		t.Errorf("resolveGitHubRepository() = %+v, want Worktree/Only", got)
	}
}

// TestOriginRemoteReadAllowsValidatedRootWithSafeDirectory checks origin lookup accepts the validated project root when git treats it as a different owner.
func TestOriginRemoteReadAllowsValidatedRootWithSafeDirectory(t *testing.T) {
	root := hostCfgTestGitRepoWithOrigin(t, "https://github.com/Safe/Repo.git")
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatalf("LookPath(git): %v", err)
	}
	bin := t.TempDir()
	wrapper := filepath.Join(bin, "git")
	script := "#!/bin/sh\nGIT_TEST_ASSUME_DIFFERENT_OWNER=1 exec " + hostCfgTestShellQuote(realGit) + " \"$@\"\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatalf("writing git wrapper: %v", err)
	}
	t.Setenv("PATH", bin)
	if got := readOriginRemoteURL(root); got != "https://github.com/Safe/Repo.git" {
		t.Errorf("readOriginRemoteURL() = %q, want Safe/Repo URL", got)
	}
	if got := resolveGitHubRepository(root); got != (githubRepository{Owner: "Safe", Repo: "Repo"}) {
		t.Errorf("resolveGitHubRepository() = %+v, want Safe/Repo", got)
	}
}

// TestOriginRemoteReadIgnoresAmbientGitEnvironment checks origin lookup reads the validated root instead of GIT_DIR, GIT_WORK_TREE or config overrides from the environment.
func TestOriginRemoteReadIgnoresAmbientGitEnvironment(t *testing.T) {
	root := hostCfgTestGitRepoWithOrigin(t, "https://github.com/Validated/Root.git")
	decoy := hostCfgTestGitRepoWithOrigin(t, "https://github.com/Decoy/Evil.git")
	t.Setenv("GIT_DIR", filepath.Join(decoy, ".git"))
	t.Setenv("GIT_WORK_TREE", decoy)
	t.Setenv("GIT_CONFIG_GLOBAL", filepath.Join(decoy, ".git", "config"))
	t.Setenv("GIT_CONFIG_PARAMETERS", "'remote.origin.url=https://github.com/Injected/URL.git'")
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "remote.origin.url")
	t.Setenv("GIT_CONFIG_VALUE_0", "https://github.com/Injected/URL.git")
	if got := readOriginRemoteURL(root); got != "https://github.com/Validated/Root.git" {
		t.Errorf("readOriginRemoteURL() = %q, want validated root URL", got)
	}
	if got := resolveGitHubRepository(root); got != (githubRepository{Owner: "Validated", Repo: "Root"}) {
		t.Errorf("resolveGitHubRepository() = %+v, want Validated/Root", got)
	}
}

func hostCfgTestShellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

func hostCfgTestGitRepoWithOrigin(t *testing.T, originURL string) string {
	t.Helper()
	root := projectTestRepo(t)
	if originURL != "" {
		projectTestGit(t, root, "remote", "add", "origin", originURL)
	}
	return root
}

// TestConfigEnsureDerivesGitHubRepositoryFromOrigin checks missing config, --force and existing config paths use the origin remote identity correctly.
func TestConfigEnsureDerivesGitHubRepositoryFromOrigin(t *testing.T) {
	t.Run("yaml creation", func(t *testing.T) {
		root := hostCfgTestGitRepoWithOrigin(t, "https://x-access-token:secret-token@github.com/Acme/Widget.git")
		paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		port := hostCfgTestFreePort(t)
		global := defaultGlobalConfig()
		global.PortRange = fmt.Sprintf("%d-%d", port, port)
		gotPort, err := ensureProjectConfig(paths, setupOptions{}, global)
		if err != nil {
			t.Fatalf("ensureProjectConfig() error = %v", err)
		}
		if gotPort != port {
			t.Errorf("ensureProjectConfig() port = %d, want %d", gotPort, port)
		}
		data := hostCfgTestReadFile(t, paths.Config)
		want := renderProjectConfigWithGitHub(port, 5, "none", "merge-train", githubRepository{Owner: "Acme", Repo: "Widget"})
		if !bytes.Equal(data, want) {
			t.Errorf("generated config = %q, want %q", data, want)
		}
		for _, forbidden := range []string{"secret-token", "x-access-token"} {
			if strings.Contains(string(data), forbidden) {
				t.Errorf("generated config leaked %q: %s", forbidden, data)
			}
		}
	})

	t.Run("json creation", func(t *testing.T) {
		root := hostCfgTestGitRepoWithOrigin(t, "ssh://git@github.com:2222/Other-Org/Repo.Name.git")
		paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.json"))
		port := hostCfgTestFreePort(t)
		global := defaultGlobalConfig()
		global.PortRange = fmt.Sprintf("%d-%d", port, port)
		if _, err := ensureProjectConfig(paths, setupOptions{}, global); err != nil {
			t.Fatalf("ensureProjectConfig() JSON error = %v", err)
		}
		document := hostCfgTestParseJSONConfig(t, paths.Config)
		want := hostCfgTestYAMLDocument(t, renderProjectConfigWithGitHub(port, 5, "none", "merge-train", githubRepository{Owner: "Other-Org", Repo: "Repo.Name"}))
		if !reflect.DeepEqual(document, want) {
			t.Errorf("generated JSON config = %#v, want %#v", document, want)
		}
	})

	t.Run("yaml force", func(t *testing.T) {
		root := hostCfgTestGitRepoWithOrigin(t, "git@github.com:NewOrg/NewRepo.git")
		existingPort := hostCfgTestFreePort(t)
		paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		existing := "# stale comment\n" + strings.Replace(string(renderProjectConfig(existingPort, 5, "launchd", "saved-client")), "poll-interval: 20s", "poll-interval: 5s", 1)
		hostCfgTestWriteFile(t, paths.Config, []byte(existing))
		global := defaultGlobalConfig()
		global.BackupKeep = 6
		gotPort, err := ensureProjectConfig(paths, setupOptions{Force: true}, global)
		if err != nil {
			t.Fatalf("ensureProjectConfig() force error = %v", err)
		}
		if gotPort != existingPort {
			t.Errorf("force port = %d, want %d", gotPort, existingPort)
		}
		want := renderProjectConfigWithGitHub(existingPort, 6, "launchd", "saved-client", githubRepository{Owner: "NewOrg", Repo: "NewRepo"})
		if data := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(data, want) {
			t.Errorf("force config = %q, want %q", data, want)
		}

		newPort := hostCfgTestFreePort(t)
		if _, err := ensureProjectConfig(paths, setupOptions{
			Force:      true,
			Port:       hostCfgTestIntPtr(newPort),
			Daemon:     hostCfgTestStringPtr("systemd"),
			ClientName: hostCfgTestStringPtr("flag-client"),
		}, global); err != nil {
			t.Fatalf("ensureProjectConfig() force override error = %v", err)
		}
		want = renderProjectConfigWithGitHub(newPort, 6, "systemd", "flag-client", githubRepository{Owner: "NewOrg", Repo: "NewRepo"})
		if data := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(data, want) {
			t.Errorf("force override config = %q, want %q", data, want)
		}
	})

	t.Run("json force", func(t *testing.T) {
		root := hostCfgTestGitRepoWithOrigin(t, "https://github.com/JsonOrg/JsonRepo")
		existingPort := hostCfgTestFreePort(t)
		paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.json"))
		existing := hostCfgTestYAMLDocument(t, renderProjectConfig(existingPort, 5, "none", "merge-train"))
		hostCfgTestConfigMap(t, existing, "github")["owner"] = "stale"
		hostCfgTestConfigMap(t, existing, "github")["repo"] = "stale"
		existing["custom"] = map[string]any{"stale": true}
		hostCfgTestWriteFile(t, paths.Config, hostCfgTestJSONFromDocument(t, existing))
		global := defaultGlobalConfig()
		global.BackupKeep = 6
		if _, err := ensureProjectConfig(paths, setupOptions{Force: true}, global); err != nil {
			t.Fatalf("ensureProjectConfig() JSON force error = %v", err)
		}
		document := hostCfgTestParseJSONConfig(t, paths.Config)
		want := hostCfgTestYAMLDocument(t, renderProjectConfigWithGitHub(existingPort, 6, "none", "merge-train", githubRepository{Owner: "JsonOrg", Repo: "JsonRepo"}))
		if !reflect.DeepEqual(document, want) {
			t.Errorf("force JSON config = %#v, want %#v", document, want)
		}
	})

	t.Run("existing config without force unchanged", func(t *testing.T) {
		root := hostCfgTestGitRepoWithOrigin(t, "https://github.com/RemoteOrg/RemoteRepo.git")
		existingPort := hostCfgTestFreePort(t)
		yamlPaths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		originalYAML := []byte("# keep this comment\n" + string(renderProjectConfig(existingPort, 5, "none", "merge-train")) + "# trailing comment\n")
		hostCfgTestWriteFile(t, yamlPaths.Config, originalYAML)
		if _, err := ensureProjectConfig(yamlPaths, setupOptions{}, defaultGlobalConfig()); err != nil {
			t.Fatalf("ensureProjectConfig() existing YAML error = %v", err)
		}
		if data := hostCfgTestReadFile(t, yamlPaths.Config); !bytes.Equal(data, originalYAML) {
			t.Errorf("existing YAML config was rewritten:\n%s", data)
		}
		yamlGitHub := hostCfgTestConfigMap(t, hostCfgTestYAMLDocument(t, hostCfgTestReadFile(t, yamlPaths.Config)), "github")
		if yamlGitHub["owner"] != "example" || yamlGitHub["repo"] != "project" {
			t.Errorf("existing YAML github identity = %v/%v, want placeholders", yamlGitHub["owner"], yamlGitHub["repo"])
		}

		jsonPaths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.json"))
		originalJSON := hostCfgTestJSONFromDocument(t, hostCfgTestYAMLDocument(t, renderProjectConfig(existingPort, 5, "none", "merge-train")))
		hostCfgTestWriteFile(t, jsonPaths.Config, originalJSON)
		if _, err := ensureProjectConfig(jsonPaths, setupOptions{}, defaultGlobalConfig()); err != nil {
			t.Fatalf("ensureProjectConfig() existing JSON error = %v", err)
		}
		if data := hostCfgTestReadFile(t, jsonPaths.Config); !bytes.Equal(data, originalJSON) {
			t.Errorf("existing JSON config was rewritten:\n%s", data)
		}
		jsonGitHub := hostCfgTestConfigMap(t, hostCfgTestParseJSONConfig(t, jsonPaths.Config), "github")
		if jsonGitHub["owner"] != "example" || jsonGitHub["repo"] != "project" {
			t.Errorf("existing JSON github identity = %v/%v, want placeholders", jsonGitHub["owner"], jsonGitHub["repo"])
		}
	})

	t.Run("fallback without usable origin", func(t *testing.T) {
		cases := []struct {
			name string
			root func(t *testing.T) string
		}{
			{"no origin", func(t *testing.T) string { return projectTestRepo(t) }},
			{"non github origin", func(t *testing.T) string {
				return hostCfgTestGitRepoWithOrigin(t, "https://gitlab.com/acme/widget.git")
			}},
			{"invalid github path", func(t *testing.T) string {
				return hostCfgTestGitRepoWithOrigin(t, "https://github.com/acme/widget/extra")
			}},
			{"non git directory", func(t *testing.T) string { return t.TempDir() }},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				root := c.root(t)
				paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
				port := hostCfgTestFreePort(t)
				global := defaultGlobalConfig()
				global.PortRange = fmt.Sprintf("%d-%d", port, port)
				gotPort, err := ensureProjectConfig(paths, setupOptions{}, global)
				if err != nil {
					t.Fatalf("ensureProjectConfig() fallback error = %v", err)
				}
				if gotPort != port {
					t.Errorf("fallback port = %d, want %d", gotPort, port)
				}
				want := renderProjectConfig(port, 5, "none", "merge-train")
				if data := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(data, want) {
					t.Errorf("fallback config = %q, want placeholder template %q", data, want)
				}
			})
		}
	})

	t.Run("independent of working directory", func(t *testing.T) {
		root := hostCfgTestGitRepoWithOrigin(t, "https://github.com/CwdOrg/CwdRepo.git")
		paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		port := hostCfgTestFreePort(t)
		global := defaultGlobalConfig()
		global.PortRange = fmt.Sprintf("%d-%d", port, port)
		t.Chdir(t.TempDir())
		if _, err := ensureProjectConfig(paths, setupOptions{}, global); err != nil {
			t.Fatalf("ensureProjectConfig() from other directory error = %v", err)
		}
		githubSection := hostCfgTestConfigMap(t, hostCfgTestYAMLDocument(t, hostCfgTestReadFile(t, paths.Config)), "github")
		if githubSection["owner"] != "CwdOrg" || githubSection["repo"] != "CwdRepo" {
			t.Errorf("github identity from other directory = %v/%v, want CwdOrg/CwdRepo", githubSection["owner"], githubSection["repo"])
		}
	})
}

// TestConfigEnsureGeneratesTemplateWhenMissing checks a missing config is generated from the template with the selected port and global defaults.
func TestConfigEnsureGeneratesTemplateWhenMissing(t *testing.T) {
	port := hostCfgTestFreePort(t)
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	global := defaultGlobalConfig()
	global.PortRange = fmt.Sprintf("%d-%d", port, port)

	gotPort, err := ensureProjectConfig(paths, setupOptions{MCP: true}, global)
	if err != nil {
		t.Fatalf("ensureProjectConfig() error = %v", err)
	}
	if gotPort != port {
		t.Errorf("ensureProjectConfig() port = %d, want %d", gotPort, port)
	}
	want := renderProjectConfig(port, 5, "none", "merge-train")
	if data := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(data, want) {
		t.Errorf("generated config differs from rendered template")
	}

	customPort := hostCfgTestFreePort(t)
	root = t.TempDir()
	paths = hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	global.BackupKeep = 7
	global.Daemon = "systemd"
	global.MCPClientName = "custom-client"
	global.PortRange = fmt.Sprintf("%d-%d", customPort, customPort)
	gotPort, err = ensureProjectConfig(paths, setupOptions{Daemon: hostCfgTestStringPtr("launchd"), ClientName: hostCfgTestStringPtr("flag-client")}, global)
	if err != nil {
		t.Fatalf("ensureProjectConfig() custom error = %v", err)
	}
	if gotPort != customPort {
		t.Errorf("custom ensure port = %d, want %d", gotPort, customPort)
	}
	want = renderProjectConfig(customPort, 7, "launchd", "flag-client")
	if data := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(data, want) {
		t.Errorf("custom generated config differs from expected template")
	}

	overridePort := hostCfgTestFreePort(t)
	root = t.TempDir()
	paths = hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	global.PortRange = "1-2"
	gotPort, err = ensureProjectConfig(paths, setupOptions{Port: hostCfgTestIntPtr(overridePort), MCP: true}, global)
	if err != nil {
		t.Fatalf("ensureProjectConfig() --port error = %v", err)
	}
	if gotPort != overridePort {
		t.Errorf("--port ensure port = %d, want %d", gotPort, overridePort)
	}
	if !strings.Contains(string(hostCfgTestReadFile(t, paths.Config)), fmt.Sprintf("address: 127.0.0.1:%d", overridePort)) {
		t.Errorf("generated config does not carry the --port address")
	}
}

// TestConfigEnsureUpdatesOnlySelectedKeys checks selective updates preserve untouched keys, comments and values.
func TestConfigEnsureUpdatesOnlySelectedKeys(t *testing.T) {
	existingPort := hostCfgTestFreePort(t)
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	original := "# keep this comment\n" + strings.Replace(string(renderProjectConfig(existingPort, 5, "none", "merge-train")), "poll-interval: 20s", "poll-interval: 7s", 1)
	hostCfgTestWriteFile(t, paths.Config, []byte(original))

	gotPort, err := ensureProjectConfig(paths, setupOptions{Daemon: hostCfgTestStringPtr("systemd")}, defaultGlobalConfig())
	if err != nil {
		t.Fatalf("ensureProjectConfig() daemon update error = %v", err)
	}
	if gotPort != existingPort {
		t.Errorf("daemon update returned port %d, want %d", gotPort, existingPort)
	}
	updated := hostCfgTestReadFile(t, paths.Config)
	if !strings.Contains(string(updated), "# keep this comment") {
		t.Errorf("daemon update lost comment")
	}
	var doc map[string]any
	if err := yamlv3.Unmarshal(updated, &doc); err != nil {
		t.Fatalf("decoding updated config: %v", err)
	}
	hostSection := doc["host"].(map[string]any)
	if hostSection["daemon"] != "systemd" {
		t.Errorf("host.daemon = %v, want systemd", hostSection["daemon"])
	}
	if hostSection["backup-keep"] != 5 || hostSection["mcp-client-name"] != "merge-train" {
		t.Errorf("untouched host keys changed: %+v", hostSection)
	}
	trainSection := doc["train"].(map[string]any)
	if trainSection["poll-interval"] != "7s" {
		t.Errorf("train.poll-interval = %v, want preserved 7s", trainSection["poll-interval"])
	}
	listener := doc["http"].(map[string]any)["listeners"].(map[string]any)["loopback"].(map[string]any)
	if listener["address"] != fmt.Sprintf("127.0.0.1:%d", existingPort) {
		t.Errorf("address changed unexpectedly: %v", listener["address"])
	}

	gotPort, err = ensureProjectConfig(paths, setupOptions{ClientName: hostCfgTestStringPtr("other-client")}, defaultGlobalConfig())
	if err != nil {
		t.Fatalf("ensureProjectConfig() client update error = %v", err)
	}
	if gotPort != existingPort {
		t.Errorf("client update returned port %d, want %d", gotPort, existingPort)
	}
	doc = nil
	if err := yamlv3.Unmarshal(hostCfgTestReadFile(t, paths.Config), &doc); err != nil {
		t.Fatalf("decoding client-updated config: %v", err)
	}
	hostSection = doc["host"].(map[string]any)
	if hostSection["mcp-client-name"] != "other-client" || hostSection["daemon"] != "systemd" {
		t.Errorf("host keys after client update = %+v", hostSection)
	}

	newPort := hostCfgTestFreePort(t)
	gotPort, err = ensureProjectConfig(paths, setupOptions{Port: hostCfgTestIntPtr(newPort)}, defaultGlobalConfig())
	if err != nil {
		t.Fatalf("ensureProjectConfig() port update error = %v", err)
	}
	if gotPort != newPort {
		t.Errorf("port update returned %d, want %d", gotPort, newPort)
	}
	doc = nil
	if err := yamlv3.Unmarshal(hostCfgTestReadFile(t, paths.Config), &doc); err != nil {
		t.Fatalf("decoding port-updated config: %v", err)
	}
	listener = doc["http"].(map[string]any)["listeners"].(map[string]any)["loopback"].(map[string]any)
	if listener["address"] != fmt.Sprintf("127.0.0.1:%d", newPort) {
		t.Errorf("updated address = %v, want 127.0.0.1:%d", listener["address"], newPort)
	}
	trainSection = doc["train"].(map[string]any)
	if trainSection["poll-interval"] != "7s" || doc["host"].(map[string]any)["daemon"] != "systemd" {
		t.Errorf("other values changed during port update")
	}

	before := hostCfgTestReadFile(t, paths.Config)
	gotPort, err = ensureProjectConfig(paths, setupOptions{}, defaultGlobalConfig())
	if err != nil {
		t.Fatalf("ensureProjectConfig() idempotent error = %v", err)
	}
	if gotPort != newPort {
		t.Errorf("idempotent ensure returned %d, want %d", gotPort, newPort)
	}
	if after := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(before, after) {
		t.Errorf("idempotent ensure rewrote configuration bytes")
	}
}

// TestConfigEnsureForceRewritesTemplatePreservingSelectedKeys checks --force resets other keys while preserving the CLI-table priorities.
func TestConfigEnsureForceRewritesTemplatePreservingSelectedKeys(t *testing.T) {
	existingPort := hostCfgTestFreePort(t)
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	existing := string(hostCfgTestGolden(t))
	existing = strings.Replace(existing, "address: 127.0.0.1:41731", fmt.Sprintf("address: \"[::1]:%d\"", existingPort), 1)
	existing = strings.Replace(existing, "backup-keep: 5", "backup-keep: 9", 1)
	existing = strings.Replace(existing, "daemon: none", "daemon: launchd", 1)
	existing = strings.Replace(existing, "mcp-client-name: merge-train", "mcp-client-name: saved-client", 1)
	existing = strings.Replace(existing, "poll-interval: 20s", "poll-interval: 5s", 1)
	hostCfgTestWriteFile(t, paths.Config, []byte(existing))

	global := defaultGlobalConfig()
	global.BackupKeep = 6
	gotPort, err := ensureProjectConfig(paths, setupOptions{Force: true}, global)
	if err != nil {
		t.Fatalf("ensureProjectConfig() force error = %v", err)
	}
	if gotPort != existingPort {
		t.Errorf("force returned port %d, want existing %d", gotPort, existingPort)
	}
	want := renderProjectConfig(existingPort, 6, "launchd", "saved-client")
	if data := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(data, want) {
		t.Errorf("force output differs from expected regenerated template:\n%s", data)
	}

	newPort := hostCfgTestFreePort(t)
	gotPort, err = ensureProjectConfig(paths, setupOptions{
		Force:      true,
		Port:       hostCfgTestIntPtr(newPort),
		Daemon:     hostCfgTestStringPtr("systemd"),
		ClientName: hostCfgTestStringPtr("flag-client"),
	}, global)
	if err != nil {
		t.Fatalf("ensureProjectConfig() force overrides error = %v", err)
	}
	if gotPort != newPort {
		t.Errorf("force overrides returned %d, want %d", gotPort, newPort)
	}
	want = renderProjectConfig(newPort, 6, "systemd", "flag-client")
	if data := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(data, want) {
		t.Errorf("force overrides output differs from expected regenerated template")
	}
}

// TestConfigEnsureExistingWithoutAddressAllocatesAndInserts checks a config without a loopback address receives one while other keys stay intact.
func TestConfigEnsureExistingWithoutAddressAllocatesAndInserts(t *testing.T) {
	port := hostCfgTestFreePort(t)
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	withoutAddress := strings.Replace(string(hostCfgTestGolden(t)), "      address: 127.0.0.1:41731\n", "", 1)
	withoutAddress = strings.Replace(withoutAddress, "train-capacity: 8", "train-capacity: 5", 1)
	hostCfgTestWriteFile(t, paths.Config, []byte(withoutAddress))
	global := defaultGlobalConfig()
	global.PortRange = fmt.Sprintf("%d-%d", port, port)

	gotPort, err := ensureProjectConfig(paths, setupOptions{}, global)
	if err != nil {
		t.Fatalf("ensureProjectConfig() missing address error = %v", err)
	}
	if gotPort != port {
		t.Errorf("allocated port = %d, want %d", gotPort, port)
	}
	data := hostCfgTestReadFile(t, paths.Config)
	var doc map[string]any
	if err := yamlv3.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decoding updated config: %v", err)
	}
	listener := doc["http"].(map[string]any)["listeners"].(map[string]any)["loopback"].(map[string]any)
	if listener["address"] != fmt.Sprintf("127.0.0.1:%d", port) {
		t.Errorf("inserted address = %v", listener["address"])
	}
	if doc["train"].(map[string]any)["train-capacity"] != 5 {
		t.Errorf("existing train-capacity was not preserved")
	}
	if !strings.Contains(string(data), "drain-timeout: 40s") {
		t.Errorf("existing listener settings were not preserved")
	}
}

// TestConfigEnsureExistingIPv6AddressPreserved checks an existing IPv6 loopback address is validated and kept untouched.
func TestConfigEnsureExistingIPv6AddressPreserved(t *testing.T) {
	port := hostCfgTestFreePort(t)
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	content := strings.Replace(string(hostCfgTestGolden(t)), "127.0.0.1:41731", fmt.Sprintf("\"[::1]:%d\"", port), 1)
	hostCfgTestWriteFile(t, paths.Config, []byte(content))

	gotPort, err := ensureProjectConfig(paths, setupOptions{}, defaultGlobalConfig())
	if err != nil {
		t.Fatalf("ensureProjectConfig() IPv6 error = %v", err)
	}
	if gotPort != port {
		t.Errorf("IPv6 existing port = %d, want %d", gotPort, port)
	}
	if data := hostCfgTestReadFile(t, paths.Config); string(data) != content {
		t.Errorf("IPv6 config was rewritten")
	}

	bad := strings.Replace(string(hostCfgTestGolden(t)), "127.0.0.1:41731", "\"[::1]:0\"", 1)
	hostCfgTestWriteFile(t, paths.Config, []byte(bad))
	_, err = ensureProjectConfig(paths, setupOptions{}, defaultGlobalConfig())
	var configErr *problem.ConfigError
	if !errors.As(err, &configErr) {
		t.Fatalf("IPv6 port 0 error = %v, want *problem.ConfigError", err)
	}
	if configErr.Key != "http.listeners.loopback.address" {
		t.Errorf("IPv6 port 0 error key = %q, want http.listeners.loopback.address", configErr.Key)
	}
}

// TestConfigEnsureErrorsDoNotWriteConfig checks occupied --port, exhausted range and malformed config fail without writing.
func TestConfigEnsureErrorsDoNotWriteConfig(t *testing.T) {
	t.Run("occupied --port", func(t *testing.T) {
		occupied, _ := hostCfgTestOccupiedPort(t)
		root := t.TempDir()
		paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		_, err := ensureProjectConfig(paths, setupOptions{Port: hostCfgTestIntPtr(occupied)}, defaultGlobalConfig())
		if identifierOfHostTest(err) != "port-in-use" {
			t.Fatalf("occupied --port error = %v, want port-in-use", err)
		}
		if _, statErr := os.Stat(paths.Config); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("config file exists after port-in-use failure: %v", statErr)
		}
	})

	t.Run("exhausted range", func(t *testing.T) {
		occupied, _ := hostCfgTestOccupiedPort(t)
		root := t.TempDir()
		paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		global := defaultGlobalConfig()
		global.PortRange = fmt.Sprintf("%d-%d", occupied, occupied)
		_, err := ensureProjectConfig(paths, setupOptions{}, global)
		if identifierOfHostTest(err) != "port-exhausted" {
			t.Fatalf("exhausted range error = %v, want port-exhausted", err)
		}
		if _, statErr := os.Stat(paths.Config); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("config file exists after port-exhausted failure: %v", statErr)
		}
	})

	t.Run("malformed existing config", func(t *testing.T) {
		root := t.TempDir()
		paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		hostCfgTestWriteFile(t, paths.Config, []byte("host: [\n"))
		_, err := ensureProjectConfig(paths, setupOptions{}, defaultGlobalConfig())
		var configErr *problem.ConfigError
		if !errors.As(err, &configErr) {
			t.Fatalf("malformed config error = %v, want *problem.ConfigError", err)
		}
		if got := string(hostCfgTestReadFile(t, paths.Config)); got != "host: [\n" {
			t.Errorf("malformed config was rewritten: %q", got)
		}
	})

	t.Run("invalid existing daemon", func(t *testing.T) {
		root := t.TempDir()
		paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		content := strings.Replace(string(hostCfgTestGolden(t)), "daemon: none", "daemon: upstart", 1)
		hostCfgTestWriteFile(t, paths.Config, []byte(content))
		_, err := ensureProjectConfig(paths, setupOptions{}, defaultGlobalConfig())
		var configErr *problem.ConfigError
		if !errors.As(err, &configErr) || configErr.Key != "host.daemon" {
			t.Fatalf("invalid daemon error = %v, want ConfigError on host.daemon", err)
		}
	})
}

// TestConfigEnsurePermissionErrorMapsSetupPermission checks an unwritable configuration directory surfaces setup-permission.
func TestConfigEnsurePermissionErrorMapsSetupPermission(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root bypasses directory write permissions")
	}
	root := t.TempDir()
	blocked := filepath.Join(root, "blocked")
	if err := os.MkdirAll(blocked, 0o500); err != nil {
		t.Fatalf("creating blocked directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(blocked, 0o700) })
	paths := hostCfgTestPaths(root, filepath.Join(blocked, "config.yaml"))
	_, err := ensureProjectConfig(paths, setupOptions{}, defaultGlobalConfig())
	if identifierOfHostTest(err) != "setup-permission" {
		t.Fatalf("permission error = %v, want setup-permission", err)
	}
}

func hostCfgTestParseJSONConfig(t *testing.T, path string) map[string]any {
	t.Helper()
	data := hostCfgTestReadFile(t, path)
	if trimmed := bytes.TrimSpace(data); len(trimmed) == 0 || trimmed[0] != '{' {
		t.Fatalf("configuration %s is not a JSON object: %q", path, data)
	}
	document, err := parseProjectConfigBytes(data, path)
	if err != nil {
		t.Fatalf("parsing configuration %s with speed's JSON format: %v", path, err)
	}
	return document
}

func hostCfgTestYAMLDocument(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var document map[string]any
	if err := yamlv3.Unmarshal(data, &document); err != nil {
		t.Fatalf("decoding expected YAML template: %v", err)
	}
	return document
}

func hostCfgTestJSONFromDocument(t *testing.T, document map[string]any) []byte {
	t.Helper()
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(document); err != nil {
		t.Fatalf("encoding JSON configuration: %v", err)
	}
	return buffer.Bytes()
}

func hostCfgTestConfigMap(t *testing.T, document map[string]any, path ...string) map[string]any {
	t.Helper()
	current := document
	for i, key := range path {
		next, ok := current[key].(map[string]any)
		if !ok {
			t.Fatalf("configuration path %s is %T, want an object", strings.Join(path[:i+1], "."), current[key])
		}
		current = next
	}
	return current
}

// TestConfigEnsureJSONCreateGeneratesValidJSON checks a missing .json config is generated as JSON speed parses with template values.
func TestConfigEnsureJSONCreateGeneratesValidJSON(t *testing.T) {
	port := hostCfgTestFreePort(t)
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.json"))
	global := defaultGlobalConfig()
	global.PortRange = fmt.Sprintf("%d-%d", port, port)

	gotPort, err := ensureProjectConfig(paths, setupOptions{MCP: true}, global)
	if err != nil {
		t.Fatalf("ensureProjectConfig() error = %v", err)
	}
	if gotPort != port {
		t.Errorf("ensureProjectConfig() port = %d, want %d", gotPort, port)
	}
	document := hostCfgTestParseJSONConfig(t, paths.Config)
	want := hostCfgTestYAMLDocument(t, renderProjectConfig(port, 5, "none", "merge-train"))
	if !reflect.DeepEqual(document, want) {
		t.Errorf("generated JSON config = %#v, want template values %#v", document, want)
	}
	_, snapshot, err := loadValidatedConfig(context.Background(), paths, false)
	if err != nil {
		t.Fatalf("loadValidatedConfig() on generated JSON config error = %v", err)
	}
	if snapshot.ListenAddress != fmt.Sprintf("127.0.0.1:%d", port) {
		t.Errorf("snapshot listen address = %q, want 127.0.0.1:%d", snapshot.ListenAddress, port)
	}
}

// TestConfigEnsureJSONSelectiveUpdatePreservesKeys checks daemon, client-name and port updates on JSON config keep other keys and valid JSON.
func TestConfigEnsureJSONSelectiveUpdatePreservesKeys(t *testing.T) {
	existingPort := hostCfgTestFreePort(t)
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.json"))
	initial := hostCfgTestYAMLDocument(t, renderProjectConfig(existingPort, 5, "none", "merge-train"))
	hostCfgTestConfigMap(t, initial, "train")["poll-interval"] = "7s"
	custom := map[string]any{"keep": true, "count": 3, "tags": []any{"a", "b"}}
	initial["custom"] = custom
	hostCfgTestWriteFile(t, paths.Config, hostCfgTestJSONFromDocument(t, initial))

	gotPort, err := ensureProjectConfig(paths, setupOptions{Daemon: hostCfgTestStringPtr("systemd")}, defaultGlobalConfig())
	if err != nil {
		t.Fatalf("ensureProjectConfig() daemon update error = %v", err)
	}
	if gotPort != existingPort {
		t.Errorf("daemon update returned port %d, want %d", gotPort, existingPort)
	}
	document := hostCfgTestParseJSONConfig(t, paths.Config)
	hostSection := hostCfgTestConfigMap(t, document, "host")
	if hostSection["daemon"] != "systemd" {
		t.Errorf("host.daemon = %v, want systemd", hostSection["daemon"])
	}
	if hostSection["backup-keep"] != 5 || hostSection["mcp-client-name"] != "merge-train" {
		t.Errorf("untouched host keys changed: %+v", hostSection)
	}
	if hostCfgTestConfigMap(t, document, "train")["poll-interval"] != "7s" {
		t.Errorf("train.poll-interval changed during daemon update")
	}
	if !reflect.DeepEqual(document["custom"], custom) {
		t.Errorf("custom section = %#v, want preserved %#v", document["custom"], custom)
	}
	listener := hostCfgTestConfigMap(t, document, "http", "listeners", "loopback")
	if listener["address"] != fmt.Sprintf("127.0.0.1:%d", existingPort) {
		t.Errorf("address changed unexpectedly: %v", listener["address"])
	}

	gotPort, err = ensureProjectConfig(paths, setupOptions{ClientName: hostCfgTestStringPtr("other-client")}, defaultGlobalConfig())
	if err != nil {
		t.Fatalf("ensureProjectConfig() client update error = %v", err)
	}
	if gotPort != existingPort {
		t.Errorf("client update returned port %d, want %d", gotPort, existingPort)
	}
	document = hostCfgTestParseJSONConfig(t, paths.Config)
	hostSection = hostCfgTestConfigMap(t, document, "host")
	if hostSection["mcp-client-name"] != "other-client" || hostSection["daemon"] != "systemd" {
		t.Errorf("host keys after client update = %+v", hostSection)
	}
	if hostCfgTestConfigMap(t, document, "train")["poll-interval"] != "7s" {
		t.Errorf("train.poll-interval changed during client update")
	}

	newPort := hostCfgTestFreePort(t)
	gotPort, err = ensureProjectConfig(paths, setupOptions{Port: hostCfgTestIntPtr(newPort)}, defaultGlobalConfig())
	if err != nil {
		t.Fatalf("ensureProjectConfig() port update error = %v", err)
	}
	if gotPort != newPort {
		t.Errorf("port update returned %d, want %d", gotPort, newPort)
	}
	document = hostCfgTestParseJSONConfig(t, paths.Config)
	listener = hostCfgTestConfigMap(t, document, "http", "listeners", "loopback")
	if listener["address"] != fmt.Sprintf("127.0.0.1:%d", newPort) {
		t.Errorf("updated address = %v, want 127.0.0.1:%d", listener["address"], newPort)
	}
	hostSection = hostCfgTestConfigMap(t, document, "host")
	if hostSection["daemon"] != "systemd" || hostSection["mcp-client-name"] != "other-client" {
		t.Errorf("host keys changed during port update = %+v", hostSection)
	}
	if hostCfgTestConfigMap(t, document, "train")["poll-interval"] != "7s" || !reflect.DeepEqual(document["custom"], custom) {
		t.Errorf("other sections changed during port update")
	}

	before := hostCfgTestReadFile(t, paths.Config)
	gotPort, err = ensureProjectConfig(paths, setupOptions{}, defaultGlobalConfig())
	if err != nil {
		t.Fatalf("ensureProjectConfig() idempotent error = %v", err)
	}
	if gotPort != newPort {
		t.Errorf("idempotent ensure returned %d, want %d", gotPort, newPort)
	}
	if after := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(before, after) {
		t.Errorf("idempotent ensure rewrote JSON configuration bytes")
	}
}

// TestConfigEnsureJSONForceRewritesTemplate checks --force on JSON config resets other keys and writes valid JSON with CLI-table priorities.
func TestConfigEnsureJSONForceRewritesTemplate(t *testing.T) {
	existingPort := hostCfgTestFreePort(t)
	root := t.TempDir()
	paths := hostCfgTestPaths(root, filepath.Join(root, ".merge-train", "config.json"))
	existing := hostCfgTestYAMLDocument(t, renderProjectConfig(existingPort, 5, "none", "merge-train"))
	hostCfgTestConfigMap(t, existing, "http", "listeners", "loopback")["address"] = fmt.Sprintf("[::1]:%d", existingPort)
	hostCfgTestConfigMap(t, existing, "host")["backup-keep"] = 9
	hostCfgTestConfigMap(t, existing, "host")["daemon"] = "launchd"
	hostCfgTestConfigMap(t, existing, "host")["mcp-client-name"] = "saved-client"
	hostCfgTestConfigMap(t, existing, "train")["poll-interval"] = "5s"
	existing["custom"] = map[string]any{"stale": true}
	hostCfgTestWriteFile(t, paths.Config, hostCfgTestJSONFromDocument(t, existing))

	global := defaultGlobalConfig()
	global.BackupKeep = 6
	gotPort, err := ensureProjectConfig(paths, setupOptions{Force: true}, global)
	if err != nil {
		t.Fatalf("ensureProjectConfig() force error = %v", err)
	}
	if gotPort != existingPort {
		t.Errorf("force returned port %d, want existing %d", gotPort, existingPort)
	}
	document := hostCfgTestParseJSONConfig(t, paths.Config)
	want := hostCfgTestYAMLDocument(t, renderProjectConfig(existingPort, 6, "launchd", "saved-client"))
	if !reflect.DeepEqual(document, want) {
		t.Errorf("force JSON config = %#v, want template values %#v", document, want)
	}

	newPort := hostCfgTestFreePort(t)
	gotPort, err = ensureProjectConfig(paths, setupOptions{
		Force:      true,
		Port:       hostCfgTestIntPtr(newPort),
		Daemon:     hostCfgTestStringPtr("systemd"),
		ClientName: hostCfgTestStringPtr("flag-client"),
	}, global)
	if err != nil {
		t.Fatalf("ensureProjectConfig() force overrides error = %v", err)
	}
	if gotPort != newPort {
		t.Errorf("force overrides returned %d, want %d", gotPort, newPort)
	}
	document = hostCfgTestParseJSONConfig(t, paths.Config)
	want = hostCfgTestYAMLDocument(t, renderProjectConfig(newPort, 6, "systemd", "flag-client"))
	if !reflect.DeepEqual(document, want) {
		t.Errorf("force overrides JSON config = %#v, want template values %#v", document, want)
	}
	_, snapshot, err := loadValidatedConfig(context.Background(), paths, false)
	if err != nil {
		t.Fatalf("loadValidatedConfig() after JSON force error = %v", err)
	}
	if snapshot.ListenAddress != fmt.Sprintf("127.0.0.1:%d", newPort) {
		t.Errorf("snapshot listen address after force = %q", snapshot.ListenAddress)
	}
}

// TestConfigEnsureRejectsUnsupportedExtension checks unsupported config extensions fail with config-error without creating the file.
func TestConfigEnsureRejectsUnsupportedExtension(t *testing.T) {
	t.Run("missing config", func(t *testing.T) {
		root := t.TempDir()
		configPath := filepath.Join(root, ".merge-train", "config.toml")
		paths := hostCfgTestPaths(root, configPath)
		_, err := ensureProjectConfig(paths, setupOptions{MCP: true}, defaultGlobalConfig())
		var configErr *problem.ConfigError
		if !errors.As(err, &configErr) {
			t.Fatalf("unsupported extension error = %v, want *problem.ConfigError", err)
		}
		if configErr.Key != "config" || configErr.Value != configPath {
			t.Errorf("unsupported extension error key/value = %q/%q, want config/%q", configErr.Key, configErr.Value, configPath)
		}
		if !strings.Contains(configErr.Detail, "unsupported configuration file extension") {
			t.Errorf("unsupported extension detail = %q", configErr.Detail)
		}
		if identifier, exitCode := classifyError(err); identifier != "config-error" || exitCode != 2 {
			t.Errorf("unsupported extension classification = %q/%d, want config-error/2", identifier, exitCode)
		}
		if _, statErr := os.Stat(paths.Config); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("configuration file exists at unsupported path: %v", statErr)
		}
	})

	t.Run("existing config and force", func(t *testing.T) {
		root := t.TempDir()
		configPath := filepath.Join(root, ".merge-train", "config.toml")
		paths := hostCfgTestPaths(root, configPath)
		original := []byte("host:\n  backup-keep: 5\n")
		hostCfgTestWriteFile(t, paths.Config, original)
		_, err := ensureProjectConfig(paths, setupOptions{Force: true}, defaultGlobalConfig())
		var configErr *problem.ConfigError
		if !errors.As(err, &configErr) {
			t.Fatalf("unsupported extension --force error = %v, want *problem.ConfigError", err)
		}
		if got := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(got, original) {
			t.Errorf("unsupported extension file was rewritten: %q", got)
		}
	})
}

// TestConfigSetupJSONPathGeneratesUsableConfig checks setup with a .json config path writes JSON that validation and migration accept.
func TestConfigSetupJSONPathGeneratesUsableConfig(t *testing.T) {
	port := hostCfgTestFreePort(t)
	root := t.TempDir()
	configPath := filepath.Join(root, ".merge-train", "config.json")
	globalPath := filepath.Join(t.TempDir(), "global-config.yaml")
	result := setupTestRun(t, "setup", root, configPath, setupOptions{MCP: true, Port: hostCfgTestIntPtr(port)}, globalPath, setupTestInfo(t))
	if result.Error != "" {
		t.Fatalf("runSetup() with JSON config error = %s", result.Error)
	}
	document := hostCfgTestParseJSONConfig(t, configPath)
	address := hostCfgTestConfigMap(t, document, "http", "listeners", "loopback")["address"]
	if address != fmt.Sprintf("127.0.0.1:%d", port) {
		t.Errorf("setup JSON address = %v, want 127.0.0.1:%d", address, port)
	}
	mcpData := hostCfgTestReadFile(t, filepath.Join(root, ".mcp.json"))
	if !strings.Contains(string(mcpData), fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port)) {
		t.Errorf(".mcp.json does not contain the JSON config MCP URL: %s", mcpData)
	}
}

// TestConfigSetupRejectsUnsupportedExtension checks setup with an unsupported config extension exits config-error without creating the file.
func TestConfigSetupRejectsUnsupportedExtension(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, ".merge-train", "config.toml")
	globalPath := filepath.Join(t.TempDir(), "global-config.yaml")
	result := setupTestRun(t, "setup", root, configPath, setupOptions{MCP: true}, globalPath, setupTestInfo(t))
	if result.Identifier != "config-error" || result.ExitCode != 2 {
		t.Fatalf("unsupported extension classification = %q/%d (error %q), want config-error/2", result.Identifier, result.ExitCode, result.Error)
	}
	if !strings.Contains(result.Error, "unsupported configuration file extension") {
		t.Errorf("unsupported extension error = %q, want extension detail", result.Error)
	}
	if _, statErr := os.Stat(configPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("configuration file exists at unsupported path after setup failure: %v", statErr)
	}
}

// TestConfigProcessRegistryRegistersHostModule checks importing host registers its module with the host schema resource.
func TestConfigProcessRegistryRegistersHostModule(t *testing.T) {
	module, ok := core.ProcessRegistry.Lookup("host")
	if !ok {
		t.Fatal("core.ProcessRegistry.Lookup(\"host\") did not find the host module")
	}
	if len(module.Resources) != 1 {
		t.Fatalf("registered host resources = %d, want 1", len(module.Resources))
	}
	schema, ok := module.Resources[0].(speedconfig.Schema)
	if !ok {
		t.Fatalf("registered host resource type = %T, want speedconfig.Schema", module.Resources[0])
	}
	if schema.Namespace != "host" {
		t.Errorf("registered host schema namespace = %q, want host", schema.Namespace)
	}
	if len(schema.Mounts) != 1 {
		t.Fatalf("registered host schema mounts = %d, want 1", len(schema.Mounts))
	}
	prototype, ok := schema.Mounts[0].Value.(*hostConfig)
	if !ok {
		t.Fatalf("registered host schema prototype type = %T, want *hostConfig", schema.Mounts[0].Value)
	}
	if *prototype != (hostConfig{BackupKeep: 5, Daemon: "none", MCPClientName: "merge-train"}) {
		t.Errorf("registered host schema defaults = %+v", *prototype)
	}
}

func identifierOfHostTest(err error) string {
	if err == nil {
		return ""
	}
	if identified, ok := err.(interface{ identifier() string }); ok {
		return identified.identifier()
	}
	var identified interface{ identifier() string }
	if errors.As(err, &identified) {
		return identified.identifier()
	}
	return ""
}
