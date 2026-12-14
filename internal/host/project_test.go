package host

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func projectTestGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	commandArgs := append([]string{"-C", dir}, args...)
	cmd := exec.Command("git", commandArgs...)
	cmd.Env = hostTestIsolatedEnv(t, nil)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v in %s: %v\n%s", args, dir, err, output)
	}
}

func projectTestRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	projectTestGit(t, root, "init", "-q")
	return root
}

func projectTestCanonical(t *testing.T, path string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatalf("EvalSymlinks(%q): %v", path, err)
	}
	return resolved
}

// TestProjectGitHelperIsolatesEnvironment checks the project test git helper ignores inherited home and XDG git configuration.
func TestProjectGitHelperIsolatesEnvironment(t *testing.T) {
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
	root := t.TempDir()
	projectTestGit(t, root, "init", "-q")
	if info, err := os.Stat(filepath.Join(root, ".git")); err != nil || !info.IsDir() {
		t.Fatalf(".git = (%v, %v), want directory", info, err)
	}
}

// TestProjectResolveRootReturnsWorktreeTopFromSubdirectory checks that explicit, relative and default project paths resolve to the git worktree top.
func TestProjectResolveRootReturnsWorktreeTopFromSubdirectory(t *testing.T) {
	root := projectTestRepo(t)
	sub := filepath.Join(root, "services", "api")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", sub, err)
	}
	want := projectTestCanonical(t, root)
	cases := []struct {
		name    string
		project string
		cwd     string
	}{
		{"cwd inside subdirectory", "", sub},
		{"absolute project at root", root, "/"},
		{"absolute project in subdirectory", sub, "/"},
		{"relative project from cwd", "services/api", root},
		{"dot project from subdirectory", ".", sub},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := resolveProjectRoot(c.project, c.cwd)
			if err != nil {
				t.Fatalf("resolveProjectRoot(%q, %q) returned error: %v", c.project, c.cwd, err)
			}
			if !filepath.IsAbs(got) {
				t.Errorf("resolveProjectRoot(%q, %q) = %q, want an absolute path", c.project, c.cwd, got)
			}
			if got != want {
				t.Errorf("resolveProjectRoot(%q, %q) = %q, want %q", c.project, c.cwd, got, want)
			}
		})
	}
}

// TestProjectResolveRootRejectsNonWorktree checks that directories outside a worktree fail with not-a-project.
func TestProjectResolveRootRejectsNonWorktree(t *testing.T) {
	plain := t.TempDir()
	bare := t.TempDir()
	projectTestGit(t, bare, "init", "--bare", "-q")
	cases := []struct {
		name    string
		project string
		cwd     string
	}{
		{"plain directory", plain, ""},
		{"missing path", filepath.Join(plain, "missing"), "/"},
		{"bare repository", bare, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := resolveProjectRoot(c.project, c.cwd)
			if err == nil {
				t.Fatalf("resolveProjectRoot(%q, %q) = %q, want not-a-project", c.project, c.cwd, got)
			}
			if !strings.HasPrefix(err.Error(), "not-a-project: ") {
				t.Errorf("error %q does not start with %q", err, "not-a-project: ")
			}
			var identified interface{ identifier() string }
			if !errors.As(err, &identified) || identified.identifier() != "not-a-project" {
				t.Errorf("error %v identifier = %v, want not-a-project", err, identified)
			}
			if len(c.project) > 0 && !strings.Contains(err.Error(), filepath.Clean(c.project)) {
				t.Errorf("error %q does not mention path %q", err, c.project)
			}
			if id, code := classifyError(err); id != "not-a-project" || code != 2 {
				t.Errorf("classifyError(%v) = (%q, %d), want (%q, 2)", err, id, code, "not-a-project")
			}
		})
	}
}

// TestProjectResolveConfigPathSelectsFlagEnvAndDefault checks --config priority over MERGE_TRAIN_CONFIG and relative resolution against the project root.
func TestProjectResolveConfigPathSelectsFlagEnvAndDefault(t *testing.T) {
	root := "/work/demo"
	cases := []struct {
		name     string
		flag     string
		envValue string
		want     string
	}{
		{"default", "", "", filepath.Join(root, ".merge-train", "config.yaml")},
		{"environment relative", "", "conf/env.yaml", filepath.Join(root, "conf", "env.yaml")},
		{"environment absolute", "", "/etc/merge-train/project.yaml", "/etc/merge-train/project.yaml"},
		{"flag relative", "custom.yaml", "conf/env.yaml", filepath.Join(root, "custom.yaml")},
		{"flag absolute", "/tmp/custom.yaml", "conf/env.yaml", "/tmp/custom.yaml"},
		{"flag overrides environment with parent path", "../shared.yaml", "/etc/env.yaml", "/work/shared.yaml"},
		{"environment cleaned parent path", "", "../shared.yaml", "/work/shared.yaml"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := resolveConfigPath(root, c.flag, c.envValue); got != c.want {
				t.Errorf("resolveConfigPath(%q, %q, %q) = %q, want %q", root, c.flag, c.envValue, got, c.want)
			}
		})
	}
}

// TestProjectResolveGlobalConfigPathSelectsEnvXdgAndHome checks global config precedence and absolute resolution against the caller directory.
func TestProjectResolveGlobalConfigPathSelectsEnvXdgAndHome(t *testing.T) {
	cwd := "/caller/work"
	home := "/home/user"
	xdg := "/custom/xdg"
	envWith := func(values map[string]string) func(string) string {
		return func(key string) string { return values[key] }
	}
	cases := []struct {
		name string
		env  func(string) string
		cwd  string
		home string
		xdg  string
		want string
	}{
		{
			name: "explicit absolute path wins",
			env:  envWith(map[string]string{"MERGE_TRAIN_GLOBAL_CONFIG": "/etc/merge-train/global.yaml"}),
			cwd:  cwd, home: home, xdg: xdg,
			want: "/etc/merge-train/global.yaml",
		},
		{
			name: "explicit relative path resolves against caller directory",
			env:  envWith(map[string]string{"MERGE_TRAIN_GLOBAL_CONFIG": "config/global.yaml"}),
			cwd:  cwd, home: home, xdg: xdg,
			want: "/caller/work/config/global.yaml",
		},
		{
			name: "explicit tilde is not expanded",
			env:  envWith(map[string]string{"MERGE_TRAIN_GLOBAL_CONFIG": "~/global.yaml"}),
			cwd:  cwd, home: home, xdg: xdg,
			want: "/caller/work/~/global.yaml",
		},
		{
			name: "explicit path is cleaned",
			env:  envWith(map[string]string{"MERGE_TRAIN_GLOBAL_CONFIG": "/etc/merge-train/../global.yaml"}),
			cwd:  cwd, home: home, xdg: xdg,
			want: "/etc/global.yaml",
		},
		{
			name: "xdg home used when explicit path is empty",
			env:  envWith(map[string]string{"MERGE_TRAIN_GLOBAL_CONFIG": ""}),
			cwd:  cwd, home: home, xdg: xdg,
			want: "/custom/xdg/merge-train/config.yaml",
		},
		{
			name: "relative xdg home resolves against caller directory",
			env:  envWith(nil),
			cwd:  cwd, home: home, xdg: "relative-xdg",
			want: "/caller/work/relative-xdg/merge-train/config.yaml",
		},
		{
			name: "home config used when env and xdg are empty",
			env:  envWith(nil),
			cwd:  cwd, home: home, xdg: "",
			want: "/home/user/.config/merge-train/config.yaml",
		},
		{
			name: "nil environment lookup falls back to home",
			env:  nil,
			cwd:  cwd, home: home, xdg: "",
			want: "/home/user/.config/merge-train/config.yaml",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := resolveGlobalConfigPath(c.env, c.cwd, c.home, c.xdg); got != c.want {
				t.Errorf("resolveGlobalConfigPath() = %q, want %q", got, c.want)
			}
		})
	}
}
