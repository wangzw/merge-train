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

	"github.com/wangzw/merge-train/internal/problem"
	testkitrepo "github.com/wangzw/merge-train/internal/testkit/repo"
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
	env := hostTestIsolatedEnv(t, nil)
	command := exec.Command("git", "init", "-q", root)
	command.Env = env
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("initializing git project: %v\n%s", err, output)
	}
	testkitrepo.DisableAutoMaintenance(t, "git", root, env)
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
		{name: "host flags after verb", args: []string{"version", "--project", nonProject, "--config", filepath.Join(nonProject, "missing.yaml")}},
		{name: "config before verb", args: []string{"--config", filepath.Join(nonProject, "missing.yaml"), "version"}},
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

// TestMainHelpWritesUsageToStdout checks speed-generated help exits 0, writes usage to stdout and leaves stderr empty.
func TestMainHelpWritesUsageToStdout(t *testing.T) {
	rootHelp := []string{"Usage:", "serve", "setup", "migrate", "version", "help", "completion", "--project", "--config"}
	cases := []struct {
		name  string
		args  []string
		wants []string
	}{
		{name: "no arguments", args: nil, wants: rootHelp},
		{name: "long flag", args: []string{"--help"}, wants: rootHelp},
		{name: "short flag", args: []string{"-h"}, wants: rootHelp},
		{name: "short flag true equals", args: []string{"-h=true"}, wants: rootHelp},
		{name: "short flag false equals", args: []string{"-h=false"}, wants: rootHelp},
		{name: "repeated short flag", args: []string{"-hh"}, wants: rootHelp},
		{name: "repeated short flag true equals", args: []string{"-hh=true"}, wants: rootHelp},
		{name: "short flag one equals", args: []string{"-h=1"}, wants: rootHelp},
		{name: "short flag zero equals", args: []string{"-h=0"}, wants: rootHelp},
		{name: "long flag true equals", args: []string{"--help=true"}, wants: rootHelp},
		{name: "long flag false equals", args: []string{"--help=false"}, wants: rootHelp},
		{name: "short flag true equals with option terminator", args: []string{"-h=true", "--"}, wants: rootHelp},
		{name: "short flag false equals with option terminator", args: []string{"-h=false", "--"}, wants: rootHelp},
		{name: "help command", args: []string{"help"}, wants: rootHelp},
		{name: "serve help", args: []string{"serve", "--help"}, wants: []string{"Usage:", "serve", "--project", "--config"}},
		{name: "setup help", args: []string{"--project", t.TempDir(), "setup", "-h"}, wants: []string{"Usage:", "setup", "--project", "--config", "--port", "--daemon", "--mcp", "--client-name", "--force"}},
		{name: "migrate help", args: []string{"migrate", "-h"}, wants: []string{"Usage:", "migrate", "--project", "--config"}},
		{name: "help serve", args: []string{"help", "serve"}, wants: []string{"Usage:", "serve"}},
		{name: "help setup", args: []string{"help", "setup"}, wants: []string{"Usage:", "setup", "--port"}},
		{name: "help migrate", args: []string{"help", "migrate"}, wants: []string{"Usage:", "migrate"}},
		{name: "help version", args: []string{"help", "version"}, wants: []string{"Usage:", "version"}},
		{name: "help completion", args: []string{"help", "completion"}, wants: []string{"Usage:", "completion"}},
		{name: "version help", args: []string{"version", "-h"}, wants: []string{"Usage:", "version", "--project", "--config"}},
		{name: "help option terminator alone", args: []string{"help", "--"}, wants: rootHelp},
		{name: "help option terminator before topic", args: []string{"help", "--", "serve"}, wants: []string{"Usage:", "serve"}},
		{name: "help topic before option terminator", args: []string{"help", "migrate", "--"}, wants: []string{"Usage:", "migrate"}},
		{name: "help flags before option terminator and topic", args: []string{"help", "--project", t.TempDir(), "--", "migrate"}, wants: []string{"Usage:", "migrate"}},
		{name: "help short flag false equals before option terminator and topic", args: []string{"help", "-h=false", "--", "serve"}, wants: []string{"Usage:", "serve"}},
		{name: "help short flag zero equals before option terminator and topic", args: []string{"help", "-h=0", "--", "migrate"}, wants: []string{"Usage:", "migrate"}},
		{name: "help short flag true equals before option terminator and topic", args: []string{"help", "-h=true", "--", "setup"}, wants: []string{"Help provides help"}},
		{name: "long help flag with option terminator", args: []string{"--help", "--"}, wants: rootHelp},
		{name: "root option terminator alone", args: []string{"--"}, wants: rootHelp},
		{name: "completion shell before option terminator", args: []string{"completion", "bash", "--"}, wants: []string{"bash completion"}},
		{name: "completion shell after option terminator", args: []string{"completion", "--", "bash"}, wants: []string{"bash completion"}},
		{name: "completion host flag before option terminator and shell", args: []string{"completion", "--project", t.TempDir(), "--", "zsh"}, wants: []string{"zsh completion"}},
		{name: "completion short flag false equals before option terminator and shell", args: []string{"completion", "-h=false", "--", "bash"}, wants: []string{"bash completion"}},
		{name: "completion repeated short flag false equals before option terminator and shell", args: []string{"completion", "-hh=false", "--", "bash"}, wants: []string{"bash completion"}},
		{name: "completion short flag zero equals before option terminator and shell", args: []string{"completion", "-h=0", "--", "zsh"}, wants: []string{"zsh completion"}},
		{name: "completion long flag false equals before option terminator and shell", args: []string{"completion", "--help=false", "--", "fish"}, wants: []string{"fish completion"}},
		{name: "completion short flag true equals before option terminator and shell", args: []string{"completion", "-h=true", "--", "bash"}, wants: []string{"Generate the autocompletion script for the bash shell"}},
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

// TestMainHelpAndCompletionDoNotResolveProject checks help and completion skip project resolution and runtime directory creation.
func TestMainHelpAndCompletionDoNotResolveProject(t *testing.T) {
	cases := []struct {
		name  string
		args  []string
		wants []string
	}{
		{name: "help", args: []string{"--help"}, wants: []string{"Usage:", "serve"}},
		{name: "help short flag true equals", args: []string{"-h=true"}, wants: []string{"Usage:", "serve"}},
		{name: "help with option terminator", args: []string{"help", "--"}, wants: []string{"Usage:", "serve"}},
		{name: "help with option terminator and topic", args: []string{"help", "--", "serve"}, wants: []string{"Usage:", "serve"}},
		{name: "help short flag false equals with option terminator and topic", args: []string{"help", "-h=false", "--", "serve"}, wants: []string{"Usage:", "serve"}},
		{name: "completion help", args: []string{"completion"}, wants: []string{"Usage:", "bash", "zsh"}},
		{name: "completion help with option terminator", args: []string{"completion", "--"}, wants: []string{"Usage:", "bash", "zsh"}},
		{name: "completion bash", args: []string{"completion", "bash"}, wants: []string{"bash completion"}},
		{name: "completion bash with option terminator", args: []string{"completion", "bash", "--"}, wants: []string{"bash completion"}},
		{name: "completion shell after option terminator", args: []string{"completion", "--", "bash"}, wants: []string{"bash completion"}},
		{name: "completion short flag false equals with shell after option terminator", args: []string{"completion", "-h=false", "--", "bash"}, wants: []string{"bash completion"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nonProject := t.TempDir()
			state := &mainTestState{}
			deps := mainTestDeps(nonProject, nil, t.TempDir(), state)
			var stdout, stderr bytes.Buffer
			code := runMain(tc.args, &stdout, &stderr, deps)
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
			if state.chdirCalled {
				t.Errorf("changed working directory to %q for %v", state.chdirTarget, tc.args)
			}
			if _, err := os.Stat(filepath.Join(nonProject, ".merge-train")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%v created .merge-train: %v", tc.args, err)
			}
		})
	}
}

// TestMainHelpUsageErrorsDoNotResolveProject checks unknown commands and malformed help invocations write usage errors and leave the project untouched.
func TestMainHelpUsageErrorsDoNotResolveProject(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		message string
	}{
		{name: "unknown command with long help flag", args: []string{"bogus", "--help"}, message: "unknown command"},
		{name: "unknown command with short help flag", args: []string{"bogus", "-h"}, message: "unknown command"},
		{name: "unknown command with short help equals flag", args: []string{"bogus", "-h=false"}, message: "unknown command"},
		{name: "long help flag before unknown command", args: []string{"--help", "bogus"}, message: "unknown command"},
		{name: "short help flag before unknown command", args: []string{"-h", "bogus"}, message: "unknown command"},
		{name: "short help true equals flag before unknown command", args: []string{"-h=true", "bogus"}, message: "unknown command"},
		{name: "short help false equals flag before unknown command", args: []string{"-h=false", "bogus"}, message: "unknown command"},
		{name: "unknown help topic", args: []string{"help", "bogus"}, message: "unknown help topic"},
		{name: "extra argument to help", args: []string{"help", "migrate", "extra"}, message: `unexpected argument "extra" for help`},
		{name: "unknown completion command with help", args: []string{"completion", "bogus", "--help"}, message: "unknown command"},
		{name: "unknown help topic after option terminator", args: []string{"help", "--", "bogus"}, message: "unknown help topic"},
		{name: "extra argument to help after option terminator", args: []string{"help", "migrate", "--", "extra"}, message: `unexpected argument "extra" for help`},
		{name: "extra argument to help with topic after option terminator", args: []string{"help", "--", "migrate", "extra"}, message: `unexpected argument "extra" for help`},
		{name: "help flag as topic after option terminator", args: []string{"help", "--", "--help"}, message: `unknown help topic "--help"`},
		{name: "help flag as extra argument after option terminator", args: []string{"help", "migrate", "--", "--help"}, message: `unexpected argument "--help" for help`},
		{name: "host flag as help topic after option terminator", args: []string{"help", "--", "--project"}, message: `unknown help topic "--project"`},
		{name: "unknown completion shell after option terminator", args: []string{"completion", "--", "bogus"}, message: "unknown command"},
		{name: "unknown completion shell with help after option terminator", args: []string{"completion", "--", "bogus", "--help"}, message: "unknown command"},
		{name: "extra argument to completion after option terminator", args: []string{"completion", "--", "bash", "extra"}, message: `unexpected argument "extra" for completion`},
		{name: "help flag as completion shell after option terminator", args: []string{"completion", "--", "--help"}, message: `unknown command "--help"`},
		{name: "unknown command after long help flag and option terminator", args: []string{"--help", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help flag and option terminator", args: []string{"-h", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help true equals and option terminator", args: []string{"-h=true", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help false equals and option terminator", args: []string{"-h=false", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help one equals and option terminator", args: []string{"-h=1", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help zero equals and option terminator", args: []string{"-h=0", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after repeated short help flag and option terminator", args: []string{"-hh", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after repeated short help true equals and option terminator", args: []string{"-hh=true", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after long help true equals and option terminator", args: []string{"--help=true", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after long help false equals and option terminator", args: []string{"--help=false", "--", "bogus"}, message: "unknown command"},
		{name: "known command after long help flag and option terminator", args: []string{"--help", "--", "serve"}, message: "unknown command"},
		{name: "known command after short help flag and option terminator", args: []string{"-h", "--", "serve"}, message: "unknown command"},
		{name: "known command after short help false equals and option terminator", args: []string{"-h=false", "--", "serve"}, message: "unknown command"},
		{name: "known command after option terminator", args: []string{"--", "serve"}, message: "unknown command"},
		{name: "help flag after option terminator at root", args: []string{"--", "--help"}, message: "unknown command"},
		{name: "help short help equals flag after option terminator at root", args: []string{"--", "-h=false"}, message: "unknown command"},
		{name: "unknown help topic after short help false equals and option terminator", args: []string{"help", "-h=false", "--", "bogus"}, message: "unknown help topic"},
		{name: "unknown help topic after short help true equals and option terminator", args: []string{"help", "-h=true", "--", "bogus"}, message: "unknown help topic"},
		{name: "unknown help topic after short help zero equals", args: []string{"help", "-h=0", "bogus"}, message: "unknown help topic"},
		{name: "extra argument to help after short help false equals and option terminator", args: []string{"help", "-h=false", "--", "migrate", "extra"}, message: `unexpected argument "extra" for help`},
		{name: "unknown help topic after repeated short help false equals and option terminator", args: []string{"help", "-hh=false", "--", "bogus"}, message: "unknown help topic"},
		{name: "unknown completion shell after short help false equals and option terminator", args: []string{"completion", "-h=false", "--", "bogus"}, message: "unknown command"},
		{name: "unknown completion shell after repeated short help false equals and option terminator", args: []string{"completion", "-hh=false", "--", "bogus"}, message: "unknown command"},
		{name: "unknown completion shell after short help true equals and option terminator", args: []string{"completion", "-h=true", "--", "bogus"}, message: "unknown command"},
		{name: "unknown completion shell after short help zero equals", args: []string{"completion", "-h=0", "bogus"}, message: "unknown command"},
		{name: "extra argument to completion after short help false equals and option terminator", args: []string{"completion", "-h=false", "--", "bash", "extra"}, message: `unexpected argument "extra" for completion`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nonProject := t.TempDir()
			state := &mainTestState{}
			deps := mainTestDeps(nonProject, nil, t.TempDir(), state)
			var stdout, stderr bytes.Buffer
			code := runMain(tc.args, &stdout, &stderr, deps)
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
			if state.chdirCalled {
				t.Errorf("changed working directory to %q for %v", state.chdirTarget, tc.args)
			}
			if _, err := os.Stat(filepath.Join(nonProject, ".merge-train")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%v created .merge-train: %v", tc.args, err)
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
		{name: "unknown command", args: []string{"bogus"}, message: "unknown command"},
		{name: "port out of range", args: []string{"setup", "--port", "70000"}, message: "invalid --port value 70000"},
		{name: "port non-numeric", args: []string{"setup", "--port", "http"}, message: "whole number"},
		{name: "invalid mcp value", args: []string{"setup", "--mcp=maybe"}, message: `invalid --mcp value "maybe"`},
		{name: "empty mcp value", args: []string{"setup", "--mcp="}, message: "flag --mcp requires a non-empty value"},
		{name: "unknown flag", args: []string{"setup", "--wat"}, message: "has no argument --wat"},
		{name: "setup flag on serve", args: []string{"serve", "--port", "41731"}, message: "has no argument --port"},
		{name: "missing flag value", args: []string{"setup", "--port"}, message: "flag needs an argument: --port"},
		{name: "missing mcp value", args: []string{"setup", "--mcp"}, message: "flag needs an argument: --mcp"},
		{name: "too many positionals", args: []string{"serve", "extra"}, message: "takes 0 positional argument(s)"},
		{name: "positional after option terminator", args: []string{"serve", "--", "extra"}, message: "takes 0 positional argument(s)"},
		{name: "help flag after option terminator", args: []string{"serve", "--", "--help"}, message: "takes 0 positional argument(s)"},
		{name: "setup flag after option terminator", args: []string{"setup", "--", "--force"}, message: "takes 0 positional argument(s)"},
		{name: "invalid force value", args: []string{"setup", "--force=maybe"}, message: "not a boolean"},
		{name: "invalid short help value", args: []string{"-h=maybe"}, message: "must be true or false"},
		{name: "invalid long help value", args: []string{"--help=maybe"}, message: "must be true or false"},
		{name: "invalid short help value on help", args: []string{"help", "-h=maybe"}, message: "must be true or false"},
		{name: "invalid short help value on completion", args: []string{"completion", "-h=maybe"}, message: "must be true or false"},
		{name: "empty project value", args: []string{"serve", "--project="}, message: "flag --project requires a non-empty value"},
		{name: "project before another flag", args: []string{"serve", "--project", "--config"}, message: "flag --project requires a value"},
		{name: "empty daemon value", args: []string{"setup", "--daemon="}, message: "flag --daemon requires a non-empty value"},
		{name: "daemon before another flag", args: []string{"setup", "--daemon", "--force"}, message: "flag --daemon requires a value"},
		{name: "empty client name value", args: []string{"setup", "--client-name="}, message: "flag --client-name requires a non-empty value"},
		{name: "client name before another flag", args: []string{"setup", "--client-name", "--force"}, message: "flag --client-name requires a value"},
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

// TestReportErrorRendering checks reportError prints a wrapped ConfigError without its module wrapper, keeps joined and nested joined sibling errors on separate lines, preserves the text of multi-wrapped non-join errors, and keeps other error rendering.
func TestReportErrorRendering(t *testing.T) {
	configErr := &problem.ConfigError{
		Key:    "MERGE_TRAIN_GITHUB_TOKEN",
		Value:  "empty",
		Detail: "serve requires a GitHub token",
	}
	cases := []struct {
		name     string
		err      error
		want     string
		wantCode int
	}{
		{
			name:     "wrapped config error",
			err:      fmt.Errorf("core: module %q New: %w", "train", configErr),
			want:     "config-error: MERGE_TRAIN_GITHUB_TOKEN (empty): serve requires a GitHub token\n",
			wantCode: 2,
		},
		{
			name:     "unwrapped config error",
			err:      configErr,
			want:     "config-error: MERGE_TRAIN_GITHUB_TOKEN (empty): serve requires a GitHub token\n",
			wantCode: 2,
		},
		{
			name:     "config error joined with cleanup failure",
			err:      errors.Join(configErr, errors.New("unlock daemon lock: boom")),
			want:     "config-error: MERGE_TRAIN_GITHUB_TOKEN (empty): serve requires a GitHub token\nunlock daemon lock: boom\n",
			wantCode: 2,
		},
		{
			name: "wrapped config error joined with cleanup failure",
			err: errors.Join(
				fmt.Errorf("core: module %q New: %w", "train", configErr),
				errors.New(`core: module "db.sqlite" Close: boom`),
			),
			want:     "config-error: MERGE_TRAIN_GITHUB_TOKEN (empty): serve requires a GitHub token\ncore: module \"db.sqlite\" Close: boom\n",
			wantCode: 2,
		},
		{
			name: "config error joined with wrapped cleanup failures",
			err: errors.Join(
				fmt.Errorf("core: module %q New: %w", "train", configErr),
				fmt.Errorf("remove runtime record: %w", errors.New("boom")),
				fmt.Errorf("release daemon lock: %w", errors.New("boom")),
			),
			want:     "config-error: MERGE_TRAIN_GITHUB_TOKEN (empty): serve requires a GitHub token\nremove runtime record: boom\nrelease daemon lock: boom\n",
			wantCode: 2,
		},
		{
			name: "nested joins from serve failure and cleanup",
			err: errors.Join(
				errors.Join(
					fmt.Errorf("core: module %q New: %w", "train", configErr),
					fmt.Errorf("core: module %q Close: %w", "db.sqlite", errors.New("boom")),
				),
				fmt.Errorf("remove runtime record: %w", errors.New("boom")),
				fmt.Errorf("release daemon lock: %w", errors.New("boom")),
			),
			want:     "config-error: MERGE_TRAIN_GITHUB_TOKEN (empty): serve requires a GitHub token\ncore: module \"db.sqlite\" Close: boom\nremove runtime record: boom\nrelease daemon lock: boom\n",
			wantCode: 2,
		},
		{
			name:     "multi-wrapped config error keeps outer message",
			err:      fmt.Errorf("load failed: %w; closing the file also failed: %w", configErr, errors.New("boom")),
			want:     "load failed: config-error: MERGE_TRAIN_GITHUB_TOKEN (empty): serve requires a GitHub token; closing the file also failed: boom\n",
			wantCode: 2,
		},
		{
			name:     "identified config error without ConfigError value",
			err:      fmt.Errorf("core: module %q New: %w", "http", errorTestIdentified{id: "config-error"}),
			want:     "config-error: core: module \"http\" New: config-error: test failure\n",
			wantCode: 2,
		},
		{
			name:     "startup failed error",
			err:      errors.New(`core: module "train" New: boom`),
			want:     "startup-failed: core: module \"train\" New: boom\n",
			wantCode: 1,
		},
		{
			name:     "not a project error",
			err:      &notAProjectError{path: "/tmp/project"},
			want:     "not-a-project: /tmp/project\n",
			wantCode: 2,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			code := reportError(&stderr, tc.err)
			if code != tc.wantCode {
				t.Errorf("exit code = %d, want %d", code, tc.wantCode)
			}
			if got := stderr.String(); got != tc.want {
				t.Errorf("stderr = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestMainSetupFlagsDecodeIntoAction checks the client action decodes setup flags and applies them through the existing setup orchestration.
func TestMainSetupFlagsDecodeIntoAction(t *testing.T) {
	root := mainTestGitProject(t)
	port := hostCfgTestFreePort(t)
	original, err := os.Getwd()
	if err != nil {
		t.Fatalf("reading working directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(original) })
	state := &mainTestState{}
	deps := mainTestDeps(t.TempDir(), map[string]string{"XDG_CONFIG_HOME": t.TempDir()}, t.TempDir(), state)
	deps.chdir = func(dir string) error {
		state.chdirCalled = true
		state.chdirTarget = dir
		return os.Chdir(dir)
	}
	var stdout, stderr bytes.Buffer
	code := runMain([]string{
		"--project", root,
		"setup",
		"--port", fmt.Sprintf("%d", port),
		"--daemon", "none",
		"--mcp=false",
		"--client-name", "cli-client",
		"--force",
	}, &stdout, &stderr, deps)
	if code != 0 {
		t.Fatalf("setup exit code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Errorf("setup output stdout = %q, stderr = %q, want both empty", stdout.String(), stderr.String())
	}
	if !state.chdirCalled || state.chdirTarget != root {
		t.Errorf("chdir target = (%q, %v), want %q", state.chdirTarget, state.chdirCalled, root)
	}
	paths := setupTestPaths(root)
	data, err := os.ReadFile(paths.Config)
	if err != nil {
		t.Fatalf("reading generated config: %v", err)
	}
	text := string(data)
	for _, fragment := range []string{
		fmt.Sprintf("address: 127.0.0.1:%d", port),
		"daemon: none",
		"mcp-client-name: cli-client",
	} {
		if !strings.Contains(text, fragment) {
			t.Errorf("generated config missing %q:\n%s", fragment, text)
		}
	}
	if _, err := os.Stat(paths.MCP); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("setup with --mcp=false created .mcp.json: %v", err)
	}
	setupTestRequireTrainTables(t, paths.Database)
}
