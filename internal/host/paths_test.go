package host

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestPathsLayout checks the fixed runtime directory layout derived from the project root and config path.
func TestPathsLayout(t *testing.T) {
	root := t.TempDir()
	config := filepath.Join(root, "custom", "project.yaml")
	got := newRuntimePaths(root, config)

	dir := filepath.Join(root, ".merge-train")
	want := runtimePaths{
		Root:        root,
		Dir:         dir,
		Config:      config,
		Database:    filepath.Join(dir, "state.db"),
		Lock:        filepath.Join(dir, "daemon.lock"),
		Runtime:     filepath.Join(dir, "runtime.json"),
		Fingerprint: filepath.Join(dir, "schema.fingerprint"),
		Logs:        filepath.Join(dir, "logs"),
		Backups:     filepath.Join(dir, "backups"),
		Tmp:         filepath.Join(dir, "tmp"),
		Worktrees:   filepath.Join(dir, "worktrees"),
		MCP:         filepath.Join(root, ".mcp.json"),
	}
	if got != want {
		t.Fatalf("newRuntimePaths(%q, %q) = %+v, want %+v", root, config, got, want)
	}
}

// TestPathsEnsureRuntimeDirOnlyCreatesRuntimeDirectory checks that ensureRuntimeDir creates only .merge-train and no other entries.
func TestPathsEnsureRuntimeDirOnlyCreatesRuntimeDirectory(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))

	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	info, err := os.Stat(paths.Dir)
	if err != nil {
		t.Fatalf("stat runtime dir: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", paths.Dir)
	}
	if entries := pathsReadDirNames(t, paths.Dir); len(entries) != 0 {
		t.Fatalf("runtime dir entries = %v, want empty", entries)
	}
	if entries := pathsReadDirNames(t, root); !reflect.DeepEqual(entries, []string{".merge-train"}) {
		t.Fatalf("project root entries = %v, want [.merge-train]", entries)
	}
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("second ensureRuntimeDir: %v", err)
	}
}

// TestPathsPrepareRuntimeLayout checks subdirectory creation, stale runtime record removal and the exact .gitignore content.
func TestPathsPrepareRuntimeLayout(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	if err := os.WriteFile(paths.Runtime, []byte(`{"pid":4242}`), 0o644); err != nil {
		t.Fatalf("write stale runtime record: %v", err)
	}
	if err := os.WriteFile(paths.Config, []byte("host:\n  daemon: none\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	if err := prepareRuntimeLayout(paths); err != nil {
		t.Fatalf("prepareRuntimeLayout: %v", err)
	}
	for _, dir := range []string{paths.Logs, paths.Backups, paths.Tmp, paths.Worktrees} {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat %s: %v", dir, err)
		}
		if !info.IsDir() {
			t.Fatalf("%s is not a directory", dir)
		}
	}
	if _, err := os.Stat(paths.Runtime); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat stale runtime record: err = %v, want not exist", err)
	}

	gitignore := filepath.Join(paths.Dir, ".gitignore")
	content, err := os.ReadFile(gitignore)
	if err != nil {
		t.Fatalf("read .gitignore: %v", err)
	}
	if string(content) != "*\n!.gitignore\n" {
		t.Fatalf(".gitignore content = %q, want %q", string(content), "*\n!.gitignore\n")
	}
	lines := strings.Split(strings.TrimSuffix(string(content), "\n"), "\n")
	if len(lines) != 2 || lines[0] != "*" || lines[1] != "!.gitignore" {
		t.Fatalf(".gitignore lines = %q, want [* !.gitignore]", lines)
	}

	configContent, err := os.ReadFile(paths.Config)
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	if string(configContent) != "host:\n  daemon: none\n" {
		t.Fatalf("config content = %q, want unchanged", string(configContent))
	}
	wantEntries := []string{".gitignore", "backups", "config.yaml", "logs", "tmp", "worktrees"}
	if entries := pathsReadDirNames(t, paths.Dir); !reflect.DeepEqual(entries, wantEntries) {
		t.Fatalf("runtime dir entries = %v, want %v", entries, wantEntries)
	}
}

// TestPathsPrepareRuntimeLayoutCreatesRuntimeDir checks that prepareRuntimeLayout works without a prior ensureRuntimeDir call.
func TestPathsPrepareRuntimeLayoutCreatesRuntimeDir(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))

	if err := prepareRuntimeLayout(paths); err != nil {
		t.Fatalf("prepareRuntimeLayout: %v", err)
	}
	if info, err := os.Stat(paths.Dir); err != nil || !info.IsDir() {
		t.Fatalf("stat runtime dir: info = %v, err = %v", info, err)
	}
}

func pathsReadDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}
