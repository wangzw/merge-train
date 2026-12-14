package testkit

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"path"
	"sort"
	"strings"
	"testing"

	"github.com/wangzw/merge-train/internal/testkit/repo"
)

//go:embed testdata/repos testdata/github testdata/config
var testdataFS embed.FS

const (
	configFixturesDir = "testdata/config"
	githubFixturesDir = "testdata/github"
	repoFixturesDir   = "testdata/repos"
)

type repoFixture struct {
	Description   string            `json:"description"`
	DefaultBranch string            `json:"default_branch"`
	Operations    []repoFixtureOp   `json:"operations"`
	ExpectedHeads map[string]string `json:"expected_heads"`
}

type repoFixtureOp struct {
	Kind   string            `json:"kind"`
	Branch string            `json:"branch"`
	Into   string            `json:"into"`
	Files  map[string]string `json:"files"`
}

// LoadConfigFixture decodes testdata/config/<name>.json into a new deep copy
// and fails t when the fixture cannot be read or decoded.
func LoadConfigFixture(t *testing.T, name string) map[string]any {
	t.Helper()
	file := fixtureJSONPath(configFixturesDir, name)
	data := readFixtureBytes(t, testdataFS, file)
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var cfg map[string]any
	if err := decoder.Decode(&cfg); err != nil {
		t.Fatalf("testkit: decode config fixture %q: %v", name, err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err == nil {
		t.Fatalf("testkit: config fixture %q contains multiple JSON values", name)
	} else if !errors.Is(err, io.EOF) {
		t.Fatalf("testkit: decode config fixture %q: %v", name, err)
	}
	if cfg == nil {
		t.Fatalf("testkit: config fixture %q is not a JSON object", name)
	}
	return normalizeFixtureValue(cfg).(map[string]any)
}

// LoadRepoFixture builds testdata/repos/<name>/commits.json in a fresh sandbox
// repository, pushes every expected branch and fails t when a head differs from
// expected_heads.
func LoadRepoFixture(t *testing.T, name string, opts ...RepoOption) *Repo {
	t.Helper()
	return loadRepoFixtureFS(t, testdataFS, name, opts...)
}

// LoadRequiredChecks decodes testdata/github/required-checks.json.
func LoadRequiredChecks(t *testing.T) []RequiredCheck {
	t.Helper()
	file := path.Join(githubFixturesDir, "required-checks.json")
	var checks []RequiredCheck
	decodeFixtureJSON(t, testdataFS, file, &checks)
	return checks
}

// LoadRunners decodes testdata/github/runners.json.
func LoadRunners(t *testing.T) []Runner {
	t.Helper()
	file := path.Join(githubFixturesDir, "runners.json")
	var runners []Runner
	decodeFixtureJSON(t, testdataFS, file, &runners)
	return runners
}

// LoadCheckRuns decodes testdata/github/check-runs/<name>.json.
func LoadCheckRuns(t *testing.T, name string) []CheckRun {
	t.Helper()
	file := fixtureJSONPath(path.Join(githubFixturesDir, "check-runs"), name)
	var runs []CheckRun
	decodeFixtureJSON(t, testdataFS, file, &runs)
	return runs
}

func loadRepoFixtureFS(t *testing.T, fsys fs.FS, name string, opts ...repo.RepoOption) *repo.Repo {
	t.Helper()
	file := path.Join(repoFixturesDir, name, "commits.json")
	data := readFixtureBytes(t, fsys, file)
	var fixture repoFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("testkit: decode repo fixture %q: %v", name, err)
	}
	if len(fixture.ExpectedHeads) == 0 {
		t.Fatalf("testkit: repo fixture %q has empty expected_heads", name)
	}
	branches := make([]string, 0, len(fixture.ExpectedHeads))
	for branch, sha := range fixture.ExpectedHeads {
		if branch == "" {
			t.Fatalf("testkit: repo fixture %q has an empty branch in expected_heads", name)
		}
		if !isHexSHA(sha) {
			t.Fatalf("testkit: repo fixture %q expected_heads[%q] = %q is not a 40-character hex SHA", name, branch, sha)
		}
		branches = append(branches, branch)
	}
	sort.Strings(branches)

	repoOpts := make([]repo.RepoOption, 0, len(opts)+1)
	if fixture.DefaultBranch != "" {
		repoOpts = append(repoOpts, repo.WithDefaultBranch(fixture.DefaultBranch))
	}
	repoOpts = append(repoOpts, opts...)
	r := repo.NewRepo(t, repoOpts...)

	for i, op := range fixture.Operations {
		switch op.Kind {
		case "commit":
			if op.Branch == "" {
				t.Fatalf("testkit: repo fixture %q operation %d: commit branch is empty", name, i)
			}
			r.Commit(op.Branch, op.Files)
		case "merge":
			if op.Branch == "" || op.Into == "" {
				t.Fatalf("testkit: repo fixture %q operation %d: merge branch and into are required", name, i)
			}
			r.Merge(op.Branch, op.Into)
		default:
			t.Fatalf("testkit: repo fixture %q operation %d: unknown kind %q", name, i, op.Kind)
		}
	}

	for _, branch := range branches {
		want := fixture.ExpectedHeads[branch]
		got := r.Head(branch)
		if got != want {
			t.Fatalf("testkit: repo fixture %q branch %q local head = %s, expected_heads = %s", name, branch, got, want)
		}
		r.Push(branch)
		remote, ok := r.RemoteHead(branch)
		if !ok {
			t.Fatalf("testkit: repo fixture %q branch %q missing on remote after push", name, branch)
		}
		if remote != want {
			t.Fatalf("testkit: repo fixture %q branch %q remote head = %s, expected_heads = %s", name, branch, remote, want)
		}
	}
	return r
}

func decodeFixtureJSON[T any](t *testing.T, fsys fs.FS, file string, out *T) {
	t.Helper()
	data := readFixtureBytes(t, fsys, file)
	if err := json.Unmarshal(data, out); err != nil {
		t.Fatalf("testkit: decode fixture %q: %v", file, err)
	}
}

func readFixtureBytes(t *testing.T, fsys fs.FS, file string) []byte {
	t.Helper()
	data, err := fs.ReadFile(fsys, file)
	if err != nil {
		t.Fatalf("testkit: read fixture %q: %v", file, err)
	}
	return data
}

func fixtureJSONPath(dir, name string) string {
	if strings.HasSuffix(name, ".json") {
		return path.Join(dir, name)
	}
	return path.Join(dir, name+".json")
}

func normalizeFixtureValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		for key, child := range v {
			v[key] = normalizeFixtureValue(child)
		}
		return v
	case []any:
		for i, child := range v {
			v[i] = normalizeFixtureValue(child)
		}
		return v
	case json.Number:
		if i, err := v.Int64(); err == nil {
			if int64(int(i)) == i {
				return int(i)
			}
			return i
		}
		if f, err := v.Float64(); err == nil {
			return f
		}
		return v.String()
	default:
		return value
	}
}

func isHexSHA(value string) bool {
	if len(value) != 40 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}
