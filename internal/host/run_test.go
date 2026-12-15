package host

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/version"
)

type mainTestState struct {
	chdirCalled bool
	chdirTarget string
	exitCalled  bool
	exitCode    int
}

func mainTestDeps(cwd string, env map[string]string, home string, state *mainTestState) mainDeps {
	return mainDeps{
		getwd: func() (string, error) { return cwd, nil },
		chdir: func(dir string) error {
			state.chdirCalled = true
			state.chdirTarget = dir
			return nil
		},
		getenv:  func(key string) string { return env[key] },
		homeDir: func() (string, error) { return home, nil },
		signals: func() (<-chan os.Signal, func()) {
			signals := make(chan os.Signal)
			return signals, func() { close(signals) }
		},
		exit: func(code int) {
			state.exitCalled = true
			state.exitCode = code
		},
		systemInfo: func() (setupSystemInfo, error) {
			return setupSystemInfo{
				HomeDir:    home,
				GOOS:       "linux",
				Executable: "/opt/merge-train/bin/merge-train",
				UID:        1234,
			}, nil
		},
	}
}

func mainTestGitProject(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	command := exec.Command("git", "init", "-q", root)
	command.Env = hostTestIsolatedEnv(t, nil)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("initializing git project: %v\n%s", err, output)
	}
	return root
}

// TestMainGitProjectHelperIsolatesEnvironment checks the main test git helper ignores inherited home and XDG git configuration.
func TestMainGitProjectHelperIsolatesEnvironment(t *testing.T) {
	fake := hostTestPoisonEnvironment(t)
	for _, path := range []string{
		filepath.Join(fake["HOME"], ".gitconfig"),
		filepath.Join(fake["XDG_CONFIG_HOME"], "git", "config"),
	} {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("creating git config directory: %v", err)
		}
		if err := os.WriteFile(path, []byte("[\n"), 0o644); err != nil {
			t.Fatalf("writing invalid git config %s: %v", path, err)
		}
	}
	root := mainTestGitProject(t)
	if info, err := os.Stat(filepath.Join(root, ".git")); err != nil || !info.IsDir() {
		t.Fatalf(".git = (%v, %v), want directory", info, err)
	}
}

// TestMainSetupReadsGlobalConfigFromXdgAndHome checks setup resolves global configuration defaults from XDG_CONFIG_HOME and the home fallback.
func TestMainSetupReadsGlobalConfigFromXdgAndHome(t *testing.T) {
	cases := []struct {
		name    string
		client  string
		keep    int
		prepare func(t *testing.T, port int, client string, keep int) (env map[string]string, home string)
	}{
		{
			name:   "xdg config home",
			client: "xdg-client",
			keep:   4,
			prepare: func(t *testing.T, port int, client string, keep int) (map[string]string, string) {
				t.Helper()
				home := t.TempDir()
				xdg := t.TempDir()
				global := filepath.Join(xdg, "merge-train", "config.yaml")
				writeMainTestGlobalConfig(t, global, port, keep, client)
				return map[string]string{"XDG_CONFIG_HOME": xdg}, home
			},
		},
		{
			name:   "home fallback",
			client: "home-client",
			keep:   6,
			prepare: func(t *testing.T, port int, client string, keep int) (map[string]string, string) {
				t.Helper()
				home := t.TempDir()
				global := filepath.Join(home, ".config", "merge-train", "config.yaml")
				writeMainTestGlobalConfig(t, global, port, keep, client)
				return map[string]string{}, home
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := mainTestGitProject(t)
			port := hostCfgTestFreePort(t)
			env, home := tc.prepare(t, port, tc.client, tc.keep)
			original, err := os.Getwd()
			if err != nil {
				t.Fatalf("reading working directory: %v", err)
			}
			t.Cleanup(func() { _ = os.Chdir(original) })
			state := &mainTestState{}
			deps := mainTestDeps(root, env, home, state)
			deps.chdir = os.Chdir
			var stdout, stderr bytes.Buffer
			code := runMain([]string{"--project", root, "setup", "--mcp=false"}, &stdout, &stderr, deps)
			if code != 0 {
				t.Fatalf("setup exit code = %d, want 0 (stderr: %s)", code, stderr.String())
			}
			paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
			data, err := os.ReadFile(paths.Config)
			if err != nil {
				t.Fatalf("reading generated config: %v", err)
			}
			config := string(data)
			for _, fragment := range []string{
				fmt.Sprintf("address: 127.0.0.1:%d", port),
				fmt.Sprintf("backup-keep: %d", tc.keep),
				"mcp-client-name: " + tc.client,
			} {
				if !strings.Contains(config, fragment) {
					t.Errorf("generated config missing %q:\n%s", fragment, config)
				}
			}
		})
	}
}

func writeMainTestGlobalConfig(t *testing.T, path string, port, keep int, client string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating global config directory: %v", err)
	}
	body := fmt.Sprintf("host:\n  port-range: \"%d-%d\"\n  backup-keep: %d\n  daemon: none\n  mcp-client-name: %s\n", port, port, keep, client)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("writing global config %s: %v", path, err)
	}
}

// TestMainVersionPrintsVersionWithoutProject checks the version command prints one line and exits 0 without resolving a project.
func TestMainVersionPrintsVersionWithoutProject(t *testing.T) {
	nonProject := t.TempDir()
	cases := []struct {
		name string
		args []string
	}{
		{name: "plain", args: []string{"version"}},
		{name: "with project flags", args: []string{"--project", nonProject, "version"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Main(tc.args, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
			}
			if want := "merge-train " + version.Version + "\n"; stdout.String() != want {
				t.Errorf("stdout = %q, want %q", stdout.String(), want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
			if _, err := os.Stat(filepath.Join(nonProject, ".merge-train")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("version created .merge-train: %v", err)
			}
		})
	}
}

// TestMainHelpWritesUsageToStdout checks help exits 0, writes usage to stdout and leaves stderr empty.
func TestMainHelpWritesUsageToStdout(t *testing.T) {
	cases := []struct {
		name  string
		args  []string
		wants []string
	}{
		{
			name:  "long flag",
			args:  []string{"--help"},
			wants: []string{"Usage:", "serve", "setup", "migrate", "version", "--project", "--config"},
		},
		{
			name:  "short flag",
			args:  []string{"-h"},
			wants: []string{"Usage:", "serve", "setup", "migrate", "version", "--project", "--config"},
		},
		{
			name:  "help command",
			args:  []string{"help"},
			wants: []string{"Usage:", "serve", "setup", "migrate", "version", "--project", "--config"},
		},
		{
			name:  "serve help",
			args:  []string{"serve", "--help"},
			wants: []string{"Usage:", "serve", "--project", "--config"},
		},
		{
			name:  "setup help",
			args:  []string{"--project", t.TempDir(), "setup", "-h"},
			wants: []string{"Usage:", "setup", "--port", "--daemon", "--mcp", "--client-name", "--force"},
		},
		{
			name:  "help subcommand",
			args:  []string{"help", "migrate"},
			wants: []string{"Usage:", "migrate"},
		},
		{
			name:  "version help",
			args:  []string{"version", "-h"},
			wants: []string{"Usage:", "version"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Main(tc.args, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr.String())
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
			text := stdout.String()
			for _, want := range tc.wants {
				if !strings.Contains(text, want) {
					t.Errorf("stdout = %q, want it to contain %q", text, want)
				}
			}
		})
	}
}

// TestMainUsageErrorsReturnTwoWithoutIdentifier checks argument errors write to stderr and exit 2.
func TestMainUsageErrorsReturnTwoWithoutIdentifier(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		message string
	}{
		{name: "missing command", args: nil, message: "missing command"},
		{name: "unknown command", args: []string{"bogus"}, message: "unknown command"},
		{name: "port out of range", args: []string{"setup", "--port", "70000"}, message: "--port"},
		{name: "invalid mcp value", args: []string{"setup", "--mcp=maybe"}, message: "--mcp"},
		{name: "unknown flag", args: []string{"setup", "--wat"}, message: "unknown flag"},
		{name: "setup flag on serve", args: []string{"serve", "--port", "41731"}, message: "only valid for setup"},
		{name: "missing flag value", args: []string{"setup", "--port"}, message: "requires a value"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Main(tc.args, &stdout, &stderr)
			if code != 2 {
				t.Fatalf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if !strings.Contains(stderr.String(), tc.message) {
				t.Errorf("stderr = %q, want %q", stderr.String(), tc.message)
			}
			if strings.Contains(stderr.String(), "startup-failed:") || strings.Contains(stderr.String(), "config-error:") {
				t.Errorf("usage error carries an identifier: %q", stderr.String())
			}
		})
	}
}

// TestMainNotAProjectReturnsTwoAndCreatesNoRuntimeDir checks project resolution failures leave no runtime directory.
func TestMainNotAProjectReturnsTwoAndCreatesNoRuntimeDir(t *testing.T) {
	t.Run("explicit project", func(t *testing.T) {
		nonProject := t.TempDir()
		var stdout, stderr bytes.Buffer
		code := Main([]string{"--project", nonProject, "setup"}, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "not-a-project:") || !strings.Contains(stderr.String(), nonProject) {
			t.Errorf("stderr = %q, want not-a-project naming %q", stderr.String(), nonProject)
		}
		if _, err := os.Stat(filepath.Join(nonProject, ".merge-train")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("not-a-project created .merge-train: %v", err)
		}
	})

	t.Run("working directory", func(t *testing.T) {
		nonProject := t.TempDir()
		state := &mainTestState{}
		deps := mainTestDeps(nonProject, nil, t.TempDir(), state)
		var stdout, stderr bytes.Buffer
		code := runMain([]string{"serve"}, &stdout, &stderr, deps)
		if code != 2 {
			t.Fatalf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "not-a-project:") {
			t.Errorf("stderr = %q, want not-a-project", stderr.String())
		}
		if state.chdirCalled {
			t.Errorf("changed working directory to %q before project validation", state.chdirTarget)
		}
		if _, err := os.Stat(filepath.Join(nonProject, ".merge-train")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("not-a-project created .merge-train: %v", err)
		}
	})
}

// TestMainResolvesProjectRootAndConfigPath checks working-directory correction and config path precedence.
func TestMainResolvesProjectRootAndConfigPath(t *testing.T) {
	t.Run("working directory corrected to worktree top", func(t *testing.T) {
		root := mainTestGitProject(t)
		subdir := filepath.Join(root, "nested", "dir")
		if err := os.MkdirAll(subdir, 0o755); err != nil {
			t.Fatalf("creating subdirectory: %v", err)
		}
		state := &mainTestState{}
		deps := mainTestDeps(subdir, nil, t.TempDir(), state)
		var stdout, stderr bytes.Buffer
		code := runMain([]string{"migrate"}, &stdout, &stderr, deps)
		wantConfig := filepath.Join(root, ".merge-train", "config.yaml")
		if code != 2 {
			t.Fatalf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "config-error:") || !strings.Contains(stderr.String(), wantConfig) {
			t.Errorf("stderr = %q, want config-error naming %q", stderr.String(), wantConfig)
		}
		if !state.chdirCalled || state.chdirTarget != root {
			t.Errorf("chdir target = (%q, %v), want %q", state.chdirTarget, state.chdirCalled, root)
		}
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", stdout.String())
		}
	})

	cases := []struct {
		name       string
		env        func(root, absConfig string) map[string]string
		args       func(root, absConfig string) []string
		wantConfig func(root, absConfig string) string
	}{
		{
			name: "default path",
			env:  func(string, string) map[string]string { return nil },
			args: func(root, _ string) []string { return []string{"--project", root, "migrate"} },
			wantConfig: func(root, _ string) string {
				return filepath.Join(root, ".merge-train", "config.yaml")
			},
		},
		{
			name: "environment relative path",
			env: func(_, _ string) map[string]string {
				return map[string]string{"MERGE_TRAIN_CONFIG": filepath.Join("cfg", "env.yaml")}
			},
			args: func(root, _ string) []string { return []string{"--project", root, "migrate"} },
			wantConfig: func(root, _ string) string {
				return filepath.Join(root, "cfg", "env.yaml")
			},
		},
		{
			name: "flag overrides environment",
			env: func(_, _ string) map[string]string {
				return map[string]string{"MERGE_TRAIN_CONFIG": filepath.Join("cfg", "env.yaml")}
			},
			args: func(root, _ string) []string {
				return []string{"--project", root, "--config", filepath.Join("cfg", "flag.yaml"), "migrate"}
			},
			wantConfig: func(root, _ string) string {
				return filepath.Join(root, "cfg", "flag.yaml")
			},
		},
		{
			name: "absolute flag after verb",
			env: func(_, _ string) map[string]string {
				return map[string]string{"MERGE_TRAIN_CONFIG": filepath.Join("cfg", "env.yaml")}
			},
			args: func(root, absConfig string) []string {
				return []string{"migrate", "--project", root, "--config", absConfig}
			},
			wantConfig: func(_, absConfig string) string { return absConfig },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := mainTestGitProject(t)
			absConfig := filepath.Join(t.TempDir(), "outside.yaml")
			state := &mainTestState{}
			deps := mainTestDeps(t.TempDir(), tc.env(root, absConfig), t.TempDir(), state)
			var stdout, stderr bytes.Buffer
			code := runMain(tc.args(root, absConfig), &stdout, &stderr, deps)
			want := tc.wantConfig(root, absConfig)
			if code != 2 {
				t.Fatalf("exit code = %d, want 2 (stderr: %s)", code, stderr.String())
			}
			if !strings.Contains(stderr.String(), "config-error:") || !strings.Contains(stderr.String(), want) {
				t.Errorf("stderr = %q, want config-error naming %q", stderr.String(), want)
			}
			if !state.chdirCalled || state.chdirTarget != root {
				t.Errorf("chdir target = (%q, %v), want %q", state.chdirTarget, state.chdirCalled, root)
			}
			if state.exitCalled {
				t.Errorf("exit function called with code %d", state.exitCode)
			}
		})
	}
}

// TestMainLockHeldReturnsOneWithHolderDetails checks a lock conflict reaches stderr with identifier and exit code 1.
func TestMainLockHeldReturnsOneWithHolderDetails(t *testing.T) {
	root := mainTestGitProject(t)
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	startedAt := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC).Format(time.RFC3339)
	handle, err := acquireLock(paths, lockHolder{
		PID:       4242,
		Project:   root,
		StartedAt: startedAt,
		Version:   "0.1.0",
		Address:   "127.0.0.1:41731",
		Config:    paths.Config,
	})
	if err != nil {
		t.Fatalf("acquireLock: %v", err)
	}
	t.Cleanup(func() { _ = handle.release() })

	state := &mainTestState{}
	deps := mainTestDeps(t.TempDir(), nil, t.TempDir(), state)
	var stdout, stderr bytes.Buffer
	code := runMain([]string{"--project", root, "migrate"}, &stdout, &stderr, deps)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1 (stderr: %s)", code, stderr.String())
	}
	for _, fragment := range []string{
		"lock-held:",
		"pid 4242",
		"started_at " + startedAt,
		"address 127.0.0.1:41731",
	} {
		if !strings.Contains(stderr.String(), fragment) {
			t.Errorf("stderr = %q, missing %q", stderr.String(), fragment)
		}
	}
	if strings.HasPrefix(stderr.String(), "startup-failed:") {
		t.Errorf("lock-held error was reclassified: %q", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
}

// TestMainUnclassifiedErrorReportsStartupFailed checks an unrecognized command failure is prefixed startup-failed with exit code 1.
func TestMainUnclassifiedErrorReportsStartupFailed(t *testing.T) {
	root := mainTestGitProject(t)
	state := &mainTestState{}
	deps := mainTestDeps(t.TempDir(), nil, t.TempDir(), state)
	deps.chdir = func(string) error { return errors.New("permission denied") }
	var stdout, stderr bytes.Buffer
	code := runMain([]string{"--project", root, "migrate"}, &stdout, &stderr, deps)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1 (stderr: %s)", code, stderr.String())
	}
	if !strings.HasPrefix(stderr.String(), "startup-failed: ") {
		t.Errorf("stderr = %q, want startup-failed prefix", stderr.String())
	}
	if !strings.Contains(stderr.String(), "permission denied") || !strings.Contains(stderr.String(), root) {
		t.Errorf("stderr = %q, want root %q and original detail", stderr.String(), root)
	}
}
