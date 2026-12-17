package host

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func resolveProjectRoot(project, cwd string) (string, error) {
	dir, err := projectDirectory(project, cwd)
	if err != nil {
		return "", err
	}
	return gitWorktreeTop(dir)
}

func projectDirectory(project, cwd string) (string, error) {
	if project == "" {
		if cwd == "" {
			return "", &notAProjectError{detail: "no project directory or working directory"}
		}
		if !filepath.IsAbs(cwd) {
			return "", &notAProjectError{path: cwd, detail: "working directory is not absolute"}
		}
		return filepath.Clean(cwd), nil
	}
	if filepath.IsAbs(project) {
		return filepath.Clean(project), nil
	}
	if cwd == "" {
		return "", &notAProjectError{path: project, detail: "cannot resolve a relative project path without a working directory"}
	}
	return filepath.Clean(filepath.Join(cwd, project)), nil
}

func gitWorktreeTop(dir string) (string, error) {
	cmd := exec.Command("git", "-C", dir, "rev-parse", "--show-toplevel")
	out, err := cmd.Output()
	if err != nil {
		return "", mapGitWorktreeError(dir, err)
	}
	top := strings.TrimRight(string(out), "\r\n")
	if top == "" {
		return "", &notAProjectError{path: dir, detail: "git returned an empty worktree top"}
	}
	if !filepath.IsAbs(top) {
		top = filepath.Join(dir, top)
	}
	top = filepath.Clean(top)
	info, statErr := os.Stat(top)
	if statErr != nil {
		return "", &notAProjectError{path: dir, detail: fmt.Sprintf("worktree top %s: %v", top, statErr)}
	}
	if !info.IsDir() {
		return "", &notAProjectError{path: dir, detail: fmt.Sprintf("worktree top %s is not a directory", top)}
	}
	return top, nil
}

func mapGitWorktreeError(dir string, err error) error {
	detail := err.Error()
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		message := strings.TrimSpace(string(exitErr.Stderr))
		if exitErr.ExitCode() >= 0 {
			if message != "" {
				detail = message
			}
			return &notAProjectError{path: dir, detail: detail}
		}
		if message != "" {
			return fmt.Errorf("resolve git worktree top for %s: %w: %s", dir, err, message)
		}
	}
	var execErr *exec.Error
	if errors.As(err, &execErr) {
		return &notAProjectError{path: dir, detail: detail}
	}
	return fmt.Errorf("resolve git worktree top for %s: %w", dir, err)
}

func resolveConfigPath(root, flag, envValue string) string {
	path := flag
	if path == "" {
		path = envValue
	}
	if path == "" {
		return filepath.Join(root, ".merge-train", "config.yaml")
	}
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Clean(filepath.Join(root, path))
}

func resolveGlobalConfigPath(env func(string) string, cwd, home, xdgConfigHome string) string {
	lookup := env
	if lookup == nil {
		lookup = func(string) string { return "" }
	}
	if path := lookup("MERGE_TRAIN_GLOBAL_CONFIG"); path != "" {
		return resolveFromDirectory(cwd, path)
	}
	if xdgConfigHome != "" {
		return resolveFromDirectory(cwd, filepath.Join(xdgConfigHome, "merge-train", "config.yaml"))
	}
	return resolveFromDirectory(cwd, filepath.Join(home, ".config", "merge-train", "config.yaml"))
}

func resolveFromDirectory(cwd, path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	if cwd == "" {
		if absolute, err := filepath.Abs(path); err == nil {
			return filepath.Clean(absolute)
		}
		return filepath.Clean(path)
	}
	return filepath.Clean(filepath.Join(cwd, path))
}
