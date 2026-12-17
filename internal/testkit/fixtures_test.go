package testkit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/wangzw/merge-train/internal/testkit/repo"
)

const fixtureHelperEnv = "MERGE_TRAIN_TESTKIT_FIXTURE_HELPER"

type repoFixtureMetadata struct {
	Description   string            `json:"description"`
	DefaultBranch string            `json:"default_branch"`
	ExpectedHeads map[string]string `json:"expected_heads"`
}

type gitProbe struct {
	gitPath string
	env     []string
}

// TestFixturesAreReadOnly checks that loading every fixture leaves testdata
// unchanged and that testdata contains no .git directories.
func TestFixturesAreReadOnly(t *testing.T) {
	before := snapshotTestdata(t)
	LoadRequiredChecks(t)
	LoadRunners(t)
	for _, name := range []string{"passed", "failed", "running"} {
		LoadCheckRuns(t, name)
	}
	LoadConfigFixture(t, "minimal")
	LoadConfigFixture(t, "multi-target")
	for _, name := range []string{"linear", "with-merge", "divergent"} {
		LoadRepoFixture(t, name)
	}
	after := snapshotTestdata(t)
	if reflect.DeepEqual(before, after) {
		return
	}
	for name, want := range before {
		if got, ok := after[name]; !ok || !bytes.Equal(got, want) {
			t.Errorf("testdata file %s changed during fixture loading", name)
		}
	}
	for name := range after {
		if _, ok := before[name]; !ok {
			t.Errorf("testdata file %s appeared during fixture loading", name)
		}
	}
}

// TestLoadRepoFixtureGraphs checks each repository fixture's expected heads,
// repeatability and commit graph shape.
func TestLoadRepoFixtureGraphs(t *testing.T) {
	for _, name := range []string{"linear", "with-merge", "divergent"} {
		t.Run(name, func(t *testing.T) {
			probe := newGitProbe(t)
			meta := readRepoFixtureMetadata(t, name)
			if len(meta.ExpectedHeads) == 0 {
				t.Fatal("fixture has empty expected_heads")
			}
			root := filepath.Join(t.TempDir(), "fixture")
			first := LoadRepoFixture(t, name)
			second := LoadRepoFixture(t, name, repo.WithRoot(root))
			if second.RemoteURL() != filepath.Join(root, "remote.git") {
				t.Fatalf("RemoteURL() = %q", second.RemoteURL())
			}
			if second.ProjectDir() != filepath.Join(root, "project") {
				t.Fatalf("ProjectDir() = %q", second.ProjectDir())
			}
			firstHeads := fixtureHeads(t, first, meta.ExpectedHeads)
			secondHeads := fixtureHeads(t, second, meta.ExpectedHeads)
			if !reflect.DeepEqual(firstHeads, secondHeads) {
				t.Fatalf("repeated loads produced different heads:\nfirst:  %v\nsecond: %v", firstHeads, secondHeads)
			}
			for branch, want := range meta.ExpectedHeads {
				for _, r := range []*Repo{first, second} {
					remote, ok := r.RemoteHead(branch)
					if !ok || remote != want {
						t.Fatalf("RemoteHead(%s) = %q, %v, want %s", branch, remote, ok, want)
					}
				}
			}
			switch name {
			case "linear":
				if merges := probe.must(t, first.ProjectDir(), "rev-list", "--merges", "HEAD"); merges != "" {
					t.Fatalf("linear fixture has merge commits: %s", merges)
				}
				if got := first.Head("HEAD"); got != meta.ExpectedHeads["main"] {
					t.Fatalf("linear HEAD = %s, want main head %s", got, meta.ExpectedHeads["main"])
				}
			case "with-merge":
				if got := first.Head("HEAD"); got != meta.ExpectedHeads["main"] {
					t.Fatalf("with-merge HEAD = %s, want main head %s", got, meta.ExpectedHeads["main"])
				}
				line := probe.must(t, first.ProjectDir(), "rev-list", "--parents", "-n", "1", "HEAD")
				fields := strings.Fields(line)
				if len(fields) != 3 {
					t.Fatalf("with-merge HEAD = %q, want a merge commit with two parents", line)
				}
				if fields[0] != meta.ExpectedHeads["main"] {
					t.Fatalf("with-merge HEAD = %s, want main head %s", fields[0], meta.ExpectedHeads["main"])
				}
			case "divergent":
				mainHead := meta.ExpectedHeads["main"]
				featureHead := meta.ExpectedHeads["feature"]
				if mainHead == "" || featureHead == "" || mainHead == featureHead {
					t.Fatalf("divergent expected heads = %v, want distinct main and feature heads", meta.ExpectedHeads)
				}
				if !probe.fails(t, first.ProjectDir(), "merge-base", "--is-ancestor", mainHead, featureHead) {
					t.Fatalf("main %s is unexpectedly an ancestor of feature %s", mainHead, featureHead)
				}
				if !probe.fails(t, first.ProjectDir(), "merge-base", "--is-ancestor", featureHead, mainHead) {
					t.Fatalf("feature %s is unexpectedly an ancestor of main %s", featureHead, mainHead)
				}
			}
		})
	}
}

// TestLoadRepoFixtureExpectedHeadsMismatch checks that a fixture whose
// expected_heads disagree with the built repository fails the test.
func TestLoadRepoFixtureExpectedHeadsMismatch(t *testing.T) {
	if os.Getenv(fixtureHelperEnv) == "mismatch" {
		fixtureJSON := []byte(`{
  "description": "mismatched expected head",
  "default_branch": "main",
  "operations": [
    {"kind": "commit", "branch": "main", "files": {"README.md": "x\n"}}
  ],
  "expected_heads": {"main": "0000000000000000000000000000000000000000"}
}`)
		fsys := fstest.MapFS{
			"testdata/repos/mismatch/commits.json": &fstest.MapFile{Data: fixtureJSON},
		}
		loadRepoFixtureFS(t, fsys, "mismatch")
		return
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve test executable: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), HangTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestLoadRepoFixtureExpectedHeadsMismatch$")
	cmd.Env = append(os.Environ(), fixtureHelperEnv+"=mismatch")
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("fixture helper timed out: %v\n%s", ctx.Err(), output)
	}
	if err == nil {
		t.Fatalf("LoadRepoFixture accepted mismatched expected_heads:\n%s", output)
	}
	if text := string(output); !strings.Contains(text, "expected_heads") || !strings.Contains(text, "mismatch") {
		t.Fatalf("failure output does not report the expected_heads mismatch:\n%s", output)
	}
}

// TestLoadConfigFixture checks config fixture values, placeholders and independent deep copies.
func TestLoadConfigFixture(t *testing.T) {
	for _, tc := range []struct {
		name           string
		allowedTargets []any
	}{
		{name: "minimal", allowedTargets: []any{"main"}},
		{name: "multi-target", allowedTargets: []any{"main", "integ/*"}},
	} {
		t.Run(tc.name+"/full_key_set", func(t *testing.T) {
			got := LoadConfigFixture(t, tc.name)
			want := expectedConfigFixture(tc.allowedTargets...)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("LoadConfigFixture(%q) = %#v, want %#v", tc.name, got, want)
			}
		})
	}
	for _, name := range []string{"minimal", "multi-target"} {
		cfg := LoadConfigFixture(t, name)
		if got := configValue(t, cfg, "http", "listeners", "loopback", "address"); got != "__LISTEN_ADDR__" {
			t.Fatalf("%s loopback address = %#v, want __LISTEN_ADDR__", name, got)
		}
		if got := configValue(t, cfg, "http", "listeners", "loopback", "drain-timeout"); got != "40s" {
			t.Fatalf("%s drain-timeout = %#v, want 40s", name, got)
		}
		if got := configValue(t, cfg, "http", "listeners", "loopback", "write-timeout"); got != "0s" {
			t.Fatalf("%s write-timeout = %#v, want 0s", name, got)
		}
		if got := configValue(t, cfg, "github", "base-url"); got != "__GITHUB_BASE_URL__" {
			t.Fatalf("%s github.base-url = %#v, want __GITHUB_BASE_URL__", name, got)
		}
		if got := configValue(t, cfg, "github", "owner"); got != "example" {
			t.Fatalf("%s github.owner = %#v, want example", name, got)
		}
		if got := configValue(t, cfg, "github", "repo"); got != "project" {
			t.Fatalf("%s github.repo = %#v, want project", name, got)
		}
		dsn, ok := configValue(t, cfg, "db", "sqlite", "dsn").(string)
		if !ok || !strings.HasPrefix(dsn, "file:.merge-train/state.db?") {
			t.Fatalf("%s db.sqlite.dsn = %#v, want a relative state.db DSN", name, configValue(t, cfg, "db", "sqlite", "dsn"))
		}
		if got := configValue(t, cfg, "train", "default_target"); got != "main" {
			t.Fatalf("%s train.default_target = %#v, want main", name, got)
		}
		if got := configValue(t, cfg, "train", "train_capacity"); got != 8 {
			t.Fatalf("%s train.train_capacity = %#v, want 8", name, got)
		}
	}
	minimal := LoadConfigFixture(t, "minimal")
	multi := LoadConfigFixture(t, "multi-target")
	if got := configValue(t, minimal, "train", "allowed_targets"); !reflect.DeepEqual(got, []any{"main"}) {
		t.Fatalf("minimal allowed_targets = %#v, want [main]", got)
	}
	if got := configValue(t, multi, "train", "allowed_targets"); !reflect.DeepEqual(got, []any{"main", "integ/*"}) {
		t.Fatalf("multi-target allowed_targets = %#v, want [main integ/*]", got)
	}

	first := LoadConfigFixture(t, "minimal")
	second := LoadConfigFixture(t, "minimal")
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("repeated config fixture loads differ:\nfirst:  %#v\nsecond: %#v", first, second)
	}
	configSection(t, first, "http", "listeners", "loopback")["address"] = "127.0.0.1:9999"
	configSection(t, first, "http", "endpoints", "api")["prefixes"].([]any)[0] = "/changed"
	configSection(t, first, "train")["allowed_targets"].([]any)[0] = "changed"
	if got := configValue(t, second, "http", "listeners", "loopback", "address"); got != "__LISTEN_ADDR__" {
		t.Fatalf("mutating one load changed another: address = %#v", got)
	}
	if got := configValue(t, second, "http", "endpoints", "api", "prefixes"); !reflect.DeepEqual(got, []any{"/api", "/mcp"}) {
		t.Fatalf("mutating one load changed another: prefixes = %#v", got)
	}
	if got := configValue(t, second, "train", "allowed_targets"); !reflect.DeepEqual(got, []any{"main"}) {
		t.Fatalf("mutating one load changed another: allowed_targets = %#v", got)
	}
	third := LoadConfigFixture(t, "minimal")
	if !reflect.DeepEqual(second, third) {
		t.Fatalf("mutating an earlier load changed a later load:\nsecond: %#v\nthird:  %#v", second, third)
	}
}

// TestLoadRequiredChecksDecodesFixture checks that required checks match the JSON fixture.
func TestLoadRequiredChecksDecodesFixture(t *testing.T) {
	got := LoadRequiredChecks(t)
	want := decodeDiskJSON[[]RequiredCheck](t, fixtureDiskPath(t, "github", "required-checks.json"))
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("LoadRequiredChecks = %#v, want %#v", got, want)
	}
	if len(got) == 0 {
		t.Fatal("required checks fixture is empty")
	}
	bound, unbound := false, false
	for _, check := range got {
		if check.Context == "" {
			t.Fatalf("required check has empty context: %#v", check)
		}
		if check.AppID == 0 {
			unbound = true
		} else {
			bound = true
		}
	}
	if !bound || !unbound {
		t.Fatalf("required checks fixture should cover bound and unbound apps: %#v", got)
	}
}

// TestLoadRunnersDecodesFixture checks that runners match the JSON fixture.
func TestLoadRunnersDecodesFixture(t *testing.T) {
	got := LoadRunners(t)
	want := decodeDiskJSON[[]Runner](t, fixtureDiskPath(t, "github", "runners.json"))
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("LoadRunners = %#v, want %#v", got, want)
	}
	if len(got) == 0 {
		t.Fatal("runners fixture is empty")
	}
	statuses := make(map[string]bool)
	for _, runner := range got {
		if runner.ID == 0 || runner.Name == "" || len(runner.Labels) == 0 {
			t.Fatalf("runner is missing fields: %#v", runner)
		}
		statuses[runner.Status] = true
	}
	for _, status := range []string{"online", "offline"} {
		if !statuses[status] {
			t.Fatalf("runners fixture does not cover %s status: %#v", status, got)
		}
	}
}

// TestLoadCheckRunsDecodesFixture checks that check-run fixtures match their JSON files.
func TestLoadCheckRunsDecodesFixture(t *testing.T) {
	cases := []struct {
		name       string
		status     string
		conclusion string
	}{
		{name: "passed", status: "completed", conclusion: "success"},
		{name: "failed", status: "completed", conclusion: "failure"},
		{name: "running", status: "in_progress", conclusion: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := LoadCheckRuns(t, tc.name)
			want := decodeDiskJSON[[]CheckRun](t, fixtureDiskPath(t, "github", "check-runs", tc.name+".json"))
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("LoadCheckRuns(%q) = %#v, want %#v", tc.name, got, want)
			}
			if len(got) == 0 {
				t.Fatalf("check-runs fixture %q is empty", tc.name)
			}
			for _, run := range got {
				if run.Status != tc.status || run.Conclusion != tc.conclusion {
					t.Fatalf("check run %d = %q/%q, want %q/%q", run.ID, run.Status, run.Conclusion, tc.status, tc.conclusion)
				}
				if run.ID == 0 || run.Name == "" || run.AppID == 0 || run.CheckSuiteID == 0 || run.StartedAt.IsZero() {
					t.Fatalf("check run is missing fields: %#v", run)
				}
				if tc.status == "completed" && (run.CompletedAt.IsZero() || run.Output.Title == "") {
					t.Fatalf("completed check run is missing completion fields: %#v", run)
				}
			}
		})
	}
}

// TestLoadRequiredChecksDeepCopyIsolation checks that mutating one loaded required-checks slice leaves other loads unchanged.
func TestLoadRequiredChecksDeepCopyIsolation(t *testing.T) {
	want := decodeDiskJSON[[]RequiredCheck](t, fixtureDiskPath(t, "github", "required-checks.json"))
	first := LoadRequiredChecks(t)
	second := LoadRequiredChecks(t)
	if len(first) == 0 {
		t.Fatal("required checks fixture is empty")
	}
	first[0].Context = "mutated"
	first[0].AppID = -1
	if reflect.DeepEqual(first, want) {
		t.Fatal("mutating the first load did not change it")
	}
	if !reflect.DeepEqual(second, want) {
		t.Fatalf("mutating first load changed second: got %#v, want %#v", second, want)
	}
	if third := LoadRequiredChecks(t); !reflect.DeepEqual(third, want) {
		t.Fatalf("mutating an earlier load changed a later load: got %#v, want %#v", third, want)
	}
}

// TestLoadRunnersDeepCopyIsolation checks that mutating one loaded runners slice and its labels leaves other loads unchanged.
func TestLoadRunnersDeepCopyIsolation(t *testing.T) {
	want := decodeDiskJSON[[]Runner](t, fixtureDiskPath(t, "github", "runners.json"))
	first := LoadRunners(t)
	second := LoadRunners(t)
	if len(first) == 0 || len(first[0].Labels) == 0 {
		t.Fatal("runners fixture has no runner labels")
	}
	first[0].Name = "mutated"
	first[0].Status = "mutated"
	first[0].Labels[0] = "mutated"
	if reflect.DeepEqual(first, want) {
		t.Fatal("mutating the first load did not change it")
	}
	if !reflect.DeepEqual(second, want) {
		t.Fatalf("mutating first load changed second: got %#v, want %#v", second, want)
	}
	if third := LoadRunners(t); !reflect.DeepEqual(third, want) {
		t.Fatalf("mutating an earlier load changed a later load: got %#v, want %#v", third, want)
	}
}

// TestLoadCheckRunsDeepCopyIsolation checks that mutating one loaded check-runs slice leaves other loads unchanged.
func TestLoadCheckRunsDeepCopyIsolation(t *testing.T) {
	for _, name := range []string{"passed", "failed", "running"} {
		t.Run(name, func(t *testing.T) {
			want := decodeDiskJSON[[]CheckRun](t, fixtureDiskPath(t, "github", "check-runs", name+".json"))
			first := LoadCheckRuns(t, name)
			second := LoadCheckRuns(t, name)
			if len(first) == 0 {
				t.Fatalf("check-runs fixture %q is empty", name)
			}
			first[0].ID = -1
			first[0].Name = "mutated"
			first[0].Status = "mutated"
			first[0].Conclusion = "mutated"
			first[0].Output.Title = "mutated"
			first[0].Output.Summary = "mutated"
			first[0].StartedAt = time.Time{}
			if reflect.DeepEqual(first, want) {
				t.Fatal("mutating the first load did not change it")
			}
			if !reflect.DeepEqual(second, want) {
				t.Fatalf("mutating first load changed second: got %#v, want %#v", second, want)
			}
			if third := LoadCheckRuns(t, name); !reflect.DeepEqual(third, want) {
				t.Fatalf("mutating an earlier load changed a later load: got %#v, want %#v", third, want)
			}
		})
	}
}

func fixturePackageDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Dir(file)
}

func fixtureDiskPath(t *testing.T, parts ...string) string {
	t.Helper()
	all := append([]string{fixturePackageDir(t), "testdata"}, parts...)
	return filepath.Join(all...)
}

func decodeDiskJSON[T any](t *testing.T, path string) T {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var value T
	if err := json.Unmarshal(data, &value); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return value
}

func readRepoFixtureMetadata(t *testing.T, name string) repoFixtureMetadata {
	t.Helper()
	return decodeDiskJSON[repoFixtureMetadata](t, fixtureDiskPath(t, "repos", name, "commits.json"))
}

func snapshotTestdata(t *testing.T) map[string][]byte {
	t.Helper()
	root := fixtureDiskPath(t)
	snapshot := make(map[string][]byte)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if entry.Name() == ".git" {
				t.Errorf("testdata contains forbidden .git directory: %s", filepath.ToSlash(rel))
			}
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		snapshot[filepath.ToSlash(rel)] = data
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot testdata: %v", err)
	}
	return snapshot
}

func fixtureHeads(t *testing.T, r *Repo, expected map[string]string) map[string]string {
	t.Helper()
	heads := make(map[string]string, len(expected))
	for branch, want := range expected {
		got := r.Head(branch)
		if len(got) != 40 {
			t.Fatalf("branch %q head %q is not a 40-character SHA", branch, got)
		}
		if got != want {
			t.Fatalf("branch %q head = %s, want %s", branch, got, want)
		}
		heads[branch] = got
	}
	return heads
}

func configValue(t *testing.T, cfg map[string]any, keys ...string) any {
	t.Helper()
	var current any = cfg
	for i, key := range keys {
		section, ok := current.(map[string]any)
		if !ok {
			t.Fatalf("config path %s: value at %s is %T, not an object", strings.Join(keys, "."), strings.Join(keys[:i], "."), current)
		}
		value, ok := section[key]
		if !ok {
			t.Fatalf("config path %s: key %q missing", strings.Join(keys, "."), key)
		}
		current = value
	}
	return current
}

func configSection(t *testing.T, cfg map[string]any, keys ...string) map[string]any {
	t.Helper()
	value, ok := configValue(t, cfg, keys...).(map[string]any)
	if !ok {
		t.Fatalf("config path %s is %T, not an object", strings.Join(keys, "."), value)
	}
	return value
}

func expectedConfigFixture(allowedTargets ...any) map[string]any {
	return map[string]any{
		"host": map[string]any{
			"backup-keep":     5,
			"daemon":          "none",
			"mcp-client-name": "merge-train",
		},
		"log": map[string]any{
			"level": "info",
			"outputs": []any{
				map[string]any{
					"to":           "file",
					"format":       "json",
					"path":         ".merge-train/logs/daemon.log",
					"max-size-mb":  100,
					"max-files":    10,
					"max-age-days": 30,
				},
			},
		},
		"http": map[string]any{
			"listeners": map[string]any{
				"loopback": map[string]any{
					"address":       "__LISTEN_ADDR__",
					"drain-timeout": "40s",
					"write-timeout": "0s",
				},
			},
			"endpoints": map[string]any{
				"api": map[string]any{
					"listener":       "loopback",
					"prefixes":       []any{"/api", "/mcp"},
					"max-body-bytes": 1048576,
				},
				"ops": map[string]any{
					"listener": "loopback",
					"prefixes": []any{"/health", "/ready", "/openapi.json"},
				},
			},
		},
		"ops": map[string]any{
			"endpoint": "ops",
		},
		"mcp": map[string]any{
			"max-result-bytes": 1048576,
			"max-event-bytes":  1048576,
			"servers": map[string]any{
				"train": map[string]any{
					"endpoint": "api",
					"path":     "/mcp/train",
				},
			},
		},
		"db": map[string]any{
			"sqlite": map[string]any{
				"dsn": "file:.merge-train/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)",
			},
		},
		"github": map[string]any{
			"owner":    "example",
			"repo":     "project",
			"base-url": "__GITHUB_BASE_URL__",
		},
		"observe": map[string]any{
			"train_endpoint":  "api",
			"page_size":       200,
			"report_window":   "24h",
			"metrics":         true,
			"metrics_timeout": "2s",
		},
		"train": map[string]any{
			"default_target":  "main",
			"allowed_targets": append([]any(nil), allowedTargets...),
			"train_capacity":  8,
			"poll_interval":   "20s",
			"failure_timeout": "30m",
		},
	}
}

func newGitProbe(t *testing.T) *gitProbe {
	t.Helper()
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Fatalf("git executable not found: %v", err)
	}
	absGit, err := filepath.Abs(gitPath)
	if err != nil {
		t.Fatalf("resolve git path: %v", err)
	}
	envDir := t.TempDir()
	home := filepath.Join(envDir, "home")
	global := filepath.Join(envDir, "gitconfig")
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatalf("create isolated home: %v", err)
	}
	if err := os.WriteFile(global, nil, 0o600); err != nil {
		t.Fatalf("create isolated git config: %v", err)
	}
	env := []string{
		"HOME=" + home,
		"XDG_CONFIG_HOME=" + filepath.Join(home, ".config"),
		"GIT_CONFIG_GLOBAL=" + global,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
		"TZ=UTC",
	}
	if pathValue := os.Getenv("PATH"); pathValue != "" {
		env = append(env, "PATH="+pathValue)
	}
	if tmpDir := os.Getenv("TMPDIR"); tmpDir != "" {
		env = append(env, "TMPDIR="+tmpDir)
	}
	return &gitProbe{gitPath: absGit, env: env}
}

func (p *gitProbe) run(dir string, args ...string) (string, string, error) {
	cmd := exec.Command(p.gitPath, args...)
	cmd.Dir = dir
	cmd.Env = p.env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return strings.TrimSpace(stdout.String()), strings.TrimSpace(stderr.String()), err
}

func (p *gitProbe) must(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, stderr, err := p.run(dir, args...)
	if err != nil {
		t.Fatalf("git %s: %v: %s", strings.Join(args, " "), err, stderr)
	}
	return out
}

func (p *gitProbe) fails(t *testing.T, dir string, args ...string) bool {
	t.Helper()
	_, stderr, err := p.run(dir, args...)
	if err == nil {
		return false
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return true
	}
	t.Fatalf("git %s failed unexpectedly: %v: %s", strings.Join(args, " "), err, stderr)
	return false
}
