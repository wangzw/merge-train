package host

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

type runtimePaths struct {
	Root        string
	Dir         string
	Config      string
	Database    string
	Lock        string
	Runtime     string
	Fingerprint string
	Logs        string
	Backups     string
	Tmp         string
	Worktrees   string
	MCP         string
}

func newRuntimePaths(root, configPath string) runtimePaths {
	dir := filepath.Join(root, ".merge-train")
	return runtimePaths{
		Root:        root,
		Dir:         dir,
		Config:      configPath,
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
}

func ensureRuntimeDir(paths runtimePaths) error {
	if err := os.MkdirAll(paths.Dir, 0o755); err != nil {
		return fmt.Errorf("create runtime directory %s: %w", paths.Dir, err)
	}
	return nil
}

func prepareRuntimeLayout(paths runtimePaths) error {
	if err := ensureRuntimeDir(paths); err != nil {
		return err
	}
	for _, dir := range []string{paths.Logs, paths.Backups, paths.Tmp, paths.Worktrees} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create runtime directory %s: %w", dir, err)
		}
	}
	if err := os.Remove(paths.Runtime); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale runtime record %s: %w", paths.Runtime, err)
	}
	gitignore := filepath.Join(paths.Dir, ".gitignore")
	if err := os.WriteFile(gitignore, []byte("*\n!.gitignore\n"), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", gitignore, err)
	}
	return nil
}
