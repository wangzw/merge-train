package host

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	managedGoldenProjectRoot = "/opt/merge-train/demo"
	managedGoldenConfigPath  = "/opt/merge-train/demo/.merge-train/config.yaml"
	managedGoldenLogsDir     = "/opt/merge-train/demo/.merge-train/logs"
	managedGoldenBinary      = "/usr/local/bin/merge-train"
	managedGoldenLabelPrefix = "com.merge-train"
	managedGoldenHome        = "/home/operator"
)

func managedTestIdentifier(err error) string {
	if err == nil {
		return ""
	}
	var identified interface{ identifier() string }
	if errors.As(err, &identified) {
		return identified.identifier()
	}
	return ""
}

func managedTestAssertSystemdGolden(t *testing.T, home string, got []byte) {
	t.Helper()
	want, err := os.ReadFile(filepath.Join("testdata", "systemd.service.golden"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	normalized := bytes.ReplaceAll(got, []byte(home), []byte(managedGoldenHome))
	if !bytes.Equal(normalized, want) {
		t.Fatalf("systemd unit mismatch:\ngot:\n%s\nwant:\n%s", normalized, want)
	}
}

func managedTestOptions(home, root string) managedConfigOptions {
	return managedConfigOptions{
		ProjectRoot: root,
		ConfigPath:  filepath.Join(root, ".merge-train", "config.yaml"),
		LogsDir:     filepath.Join(root, ".merge-train", "logs"),
		Daemon:      "systemd",
		LabelPrefix: "com.merge-train",
		BinaryPath:  "/usr/local/bin/merge-train",
		GOOS:        "linux",
		HomeDir:     home,
		UID:         501,
	}
}

func managedGoldenOptions(home, daemon, goos string) managedConfigOptions {
	return managedConfigOptions{
		ProjectRoot: managedGoldenProjectRoot,
		ConfigPath:  managedGoldenConfigPath,
		LogsDir:     managedGoldenLogsDir,
		Daemon:      daemon,
		LabelPrefix: managedGoldenLabelPrefix,
		BinaryPath:  managedGoldenBinary,
		GOOS:        goos,
		HomeDir:     home,
		UID:         501,
	}
}

// TestManagedSlug checks the slug normalization rules and path hash suffix.
func TestManagedSlug(t *testing.T) {
	cases := []struct {
		name       string
		root       string
		wantPrefix string
	}{
		{name: "uppercase", root: "/tmp/MyProject", wantPrefix: "myproject"},
		{name: "non alphanumeric", root: "/tmp/my_project.v2", wantPrefix: "my-project-v2"},
		{name: "leading and trailing dashes", root: "/tmp/__My--Project__", wantPrefix: "my--project"},
		{name: "empty result", root: "/tmp/---", wantPrefix: "project"},
		{name: "non ASCII", root: "/tmp/项目", wantPrefix: "project"},
		{name: "mixed non ASCII", root: "/tmp/demo-项目", wantPrefix: "demo"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sum := sha256.Sum256([]byte(filepath.Clean(tc.root)))
			want := tc.wantPrefix + hex.EncodeToString(sum[:])[:8]
			if got := managedSlug(tc.root); got != want {
				t.Errorf("managedSlug(%q) = %q, want %q", tc.root, got, want)
			}
		})
	}
	t.Run("same basename different path", func(t *testing.T) {
		if managedSlug("/tmp/one/demo") == managedSlug("/tmp/two/demo") {
			t.Error("slugs collide for different absolute roots with the same basename")
		}
	})
}

// TestManagedLaunchdGolden checks that the launchd plist written by writeManagedConfig matches its golden file byte for byte.
func TestManagedLaunchdGolden(t *testing.T) {
	home := t.TempDir()
	res, err := writeManagedConfig(managedGoldenOptions(home, "launchd", "darwin"))
	if err != nil {
		t.Fatalf("writeManagedConfig: %v", err)
	}
	wantFile := filepath.Join(home, "Library", "LaunchAgents", managedGoldenLabelPrefix+"."+managedSlug(managedGoldenProjectRoot)+".plist")
	if res.Daemon != "launchd" || res.File != wantFile {
		t.Fatalf("result = %+v, want daemon launchd file %s", res, wantFile)
	}
	got, err := os.ReadFile(res.File)
	if err != nil {
		t.Fatalf("read %s: %v", res.File, err)
	}
	want, err := os.ReadFile(filepath.Join("testdata", "launchd.plist.golden"))
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("launchd plist mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}
	info, err := os.Stat(res.File)
	if err != nil {
		t.Fatalf("stat %s: %v", res.File, err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Errorf("mode = %o, want 644", info.Mode().Perm())
	}
}

// TestManagedSystemdGolden checks that the systemd unit written by writeManagedConfig matches its golden file byte for byte.
func TestManagedSystemdGolden(t *testing.T) {
	home := t.TempDir()
	res, err := writeManagedConfig(managedGoldenOptions(home, "systemd", "linux"))
	if err != nil {
		t.Fatalf("writeManagedConfig: %v", err)
	}
	wantFile := filepath.Join(home, ".config", "systemd", "user", managedSlug(managedGoldenProjectRoot)+".service")
	if res.Daemon != "systemd" || res.File != wantFile {
		t.Fatalf("result = %+v, want daemon systemd file %s", res, wantFile)
	}
	got, err := os.ReadFile(res.File)
	if err != nil {
		t.Fatalf("read %s: %v", res.File, err)
	}
	managedTestAssertSystemdGolden(t, home, got)
	info, err := os.Stat(res.File)
	if err != nil {
		t.Fatalf("stat %s: %v", res.File, err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Errorf("mode = %o, want 644", info.Mode().Perm())
	}
}

// TestManagedAutoSelectsDaemonByGOOS checks that auto resolves by injected GOOS and falls back to none.
func TestManagedAutoSelectsDaemonByGOOS(t *testing.T) {
	cases := []struct {
		name       string
		goos       string
		wantDaemon string
	}{
		{name: "darwin", goos: "darwin", wantDaemon: "launchd"},
		{name: "linux", goos: "linux", wantDaemon: "systemd"},
		{name: "other", goos: "freebsd", wantDaemon: "none"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			root := filepath.Join(home, "demo")
			opts := managedTestOptions(home, root)
			opts.Daemon = "auto"
			opts.GOOS = tc.goos
			res, err := writeManagedConfig(opts)
			if err != nil {
				t.Fatalf("writeManagedConfig: %v", err)
			}
			if res.Daemon != tc.wantDaemon {
				t.Fatalf("daemon = %q, want %q", res.Daemon, tc.wantDaemon)
			}
			switch tc.wantDaemon {
			case "launchd":
				wantFile := filepath.Join(home, "Library", "LaunchAgents", "com.merge-train."+managedSlug(root)+".plist")
				if res.File != wantFile {
					t.Errorf("file = %q, want %q", res.File, wantFile)
				}
				if _, err := os.Stat(wantFile); err != nil {
					t.Errorf("stat %s: %v", wantFile, err)
				}
			case "systemd":
				wantFile := filepath.Join(home, ".config", "systemd", "user", managedSlug(root)+".service")
				if res.File != wantFile {
					t.Errorf("file = %q, want %q", res.File, wantFile)
				}
				if _, err := os.Stat(wantFile); err != nil {
					t.Errorf("stat %s: %v", wantFile, err)
				}
			case "none":
				if res.File != "" {
					t.Errorf("file = %q, want empty", res.File)
				}
				if len(res.LoadCommands) != 0 || len(res.UnloadCommands) != 0 {
					t.Errorf("commands = %v / %v, want none", res.LoadCommands, res.UnloadCommands)
				}
				entries, err := os.ReadDir(home)
				if err != nil {
					t.Fatalf("read dir %s: %v", home, err)
				}
				if len(entries) != 0 {
					t.Errorf("none created entries: %v", entries)
				}
			}
		})
	}
}

// TestManagedNoneWritesNothing checks that none creates no managed file and leaves existing files alone.
func TestManagedNoneWritesNothing(t *testing.T) {
	t.Run("no files created", func(t *testing.T) {
		home := t.TempDir()
		opts := managedTestOptions(home, filepath.Join(home, "demo"))
		opts.Daemon = "none"
		res, err := writeManagedConfig(opts)
		if err != nil {
			t.Fatalf("writeManagedConfig: %v", err)
		}
		if res.Daemon != "none" || res.File != "" || len(res.LoadCommands) != 0 || len(res.UnloadCommands) != 0 {
			t.Errorf("result = %+v, want empty none result", res)
		}
		entries, err := os.ReadDir(home)
		if err != nil {
			t.Fatalf("read dir %s: %v", home, err)
		}
		if len(entries) != 0 {
			t.Errorf("none created entries: %v", entries)
		}
	})

	t.Run("existing file kept", func(t *testing.T) {
		home := t.TempDir()
		dir := filepath.Join(home, "Library", "LaunchAgents")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		existing := filepath.Join(dir, "existing.plist")
		if err := os.WriteFile(existing, []byte("keep"), 0o644); err != nil {
			t.Fatalf("write existing: %v", err)
		}
		opts := managedTestOptions(home, filepath.Join(home, "demo"))
		opts.Daemon = "none"
		if _, err := writeManagedConfig(opts); err != nil {
			t.Fatalf("writeManagedConfig: %v", err)
		}
		got, err := os.ReadFile(existing)
		if err != nil {
			t.Fatalf("read existing: %v", err)
		}
		if string(got) != "keep" {
			t.Errorf("existing content = %q, want keep", got)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read dir: %v", err)
		}
		if len(entries) != 1 {
			t.Errorf("entries = %v, want only existing.plist", entries)
		}
	})
}

// TestManagedCommandsIncludeLoadAndUnload checks that results return load and unload commands without executing them.
func TestManagedCommandsIncludeLoadAndUnload(t *testing.T) {
	t.Run("launchd", func(t *testing.T) {
		home := t.TempDir()
		root := filepath.Join(home, "demo")
		opts := managedTestOptions(home, root)
		opts.Daemon = "launchd"
		opts.GOOS = "darwin"
		opts.UID = 501
		res, err := writeManagedConfig(opts)
		if err != nil {
			t.Fatalf("writeManagedConfig: %v", err)
		}
		wantLoad := []string{fmt.Sprintf("launchctl bootstrap gui/501 %s", res.File)}
		wantUnload := []string{fmt.Sprintf("launchctl bootout gui/501 %s", res.File)}
		if !reflect.DeepEqual(res.LoadCommands, wantLoad) {
			t.Errorf("load commands = %v, want %v", res.LoadCommands, wantLoad)
		}
		if !reflect.DeepEqual(res.UnloadCommands, wantUnload) {
			t.Errorf("unload commands = %v, want %v", res.UnloadCommands, wantUnload)
		}
	})

	t.Run("systemd", func(t *testing.T) {
		home := t.TempDir()
		root := filepath.Join(home, "demo")
		opts := managedTestOptions(home, root)
		res, err := writeManagedConfig(opts)
		if err != nil {
			t.Fatalf("writeManagedConfig: %v", err)
		}
		unit := managedSlug(root) + ".service"
		wantLoad := []string{
			"systemctl --user daemon-reload",
			"systemctl --user enable --now " + unit,
		}
		wantUnload := []string{"systemctl --user disable --now " + unit}
		if !reflect.DeepEqual(res.LoadCommands, wantLoad) {
			t.Errorf("load commands = %v, want %v", res.LoadCommands, wantLoad)
		}
		if !reflect.DeepEqual(res.UnloadCommands, wantUnload) {
			t.Errorf("unload commands = %v, want %v", res.UnloadCommands, wantUnload)
		}
	})
}

// TestManagedRendersPathsWithSpaces checks that paths containing spaces render correctly for both managed file formats.
func TestManagedRendersPathsWithSpaces(t *testing.T) {
	home := filepath.Join(t.TempDir(), "home dir")
	root := filepath.Join(home, "My Project (v2)")
	configPath := filepath.Join(root, ".merge-train", "config.yaml")
	logsDir := filepath.Join(root, ".merge-train", "logs")
	binary := "/opt/My Tools/merge-train"
	base := managedConfigOptions{
		ProjectRoot: root,
		ConfigPath:  configPath,
		LogsDir:     logsDir,
		LabelPrefix: "com.merge-train",
		BinaryPath:  binary,
		HomeDir:     home,
		UID:         501,
	}
	slug := managedSlug(root)

	t.Run("launchd", func(t *testing.T) {
		opts := base
		opts.Daemon = "launchd"
		opts.GOOS = "darwin"
		res, err := writeManagedConfig(opts)
		if err != nil {
			t.Fatalf("writeManagedConfig: %v", err)
		}
		wantFile := filepath.Join(home, "Library", "LaunchAgents", "com.merge-train."+slug+".plist")
		if res.File != wantFile {
			t.Fatalf("file = %q, want %q", res.File, wantFile)
		}
		content, err := os.ReadFile(res.File)
		if err != nil {
			t.Fatalf("read %s: %v", res.File, err)
		}
		text := string(content)
		for _, want := range []string{
			"<string>" + binary + "</string>",
			"<string>--project</string>\n\t\t<string>" + root + "</string>",
			"<key>WorkingDirectory</key>\n\t<string>" + root + "</string>",
			"<string>" + filepath.Join(logsDir, "daemon.out.log") + "</string>",
			"<string>" + filepath.Join(logsDir, "daemon.err.log") + "</string>",
		} {
			if !strings.Contains(text, want) {
				t.Errorf("plist missing %q:\n%s", want, text)
			}
		}
		wantLoad := fmt.Sprintf("launchctl bootstrap gui/501 '%s'", res.File)
		if len(res.LoadCommands) != 1 || res.LoadCommands[0] != wantLoad {
			t.Errorf("load commands = %v, want [%s]", res.LoadCommands, wantLoad)
		}
	})

	t.Run("systemd", func(t *testing.T) {
		opts := base
		opts.Daemon = "systemd"
		opts.GOOS = "linux"
		res, err := writeManagedConfig(opts)
		if err != nil {
			t.Fatalf("writeManagedConfig: %v", err)
		}
		wantFile := filepath.Join(home, ".config", "systemd", "user", slug+".service")
		if res.File != wantFile {
			t.Fatalf("file = %q, want %q", res.File, wantFile)
		}
		content, err := os.ReadFile(res.File)
		if err != nil {
			t.Fatalf("read %s: %v", res.File, err)
		}
		text := string(content)
		wantExec := `ExecStart="` + binary + `" --project "` + root + `" --config "` + configPath + `" serve`
		for _, want := range []string{
			wantExec + "\n",
			"WorkingDirectory=" + root + "\n",
			"EnvironmentFile=-" + filepath.Join(home, ".config", "merge-train", "github.env") + "\n",
			"StandardOutput=append:" + filepath.Join(logsDir, "daemon.out.log") + "\n",
			"StandardError=append:" + filepath.Join(logsDir, "daemon.err.log") + "\n",
		} {
			if !strings.Contains(text, want) {
				t.Errorf("unit missing %q:\n%s", want, text)
			}
		}
	})
}

// TestManagedSystemdEnvironmentFileRendering checks that the generated unit renders the optional GitHub environment file path with raw EnvironmentFile semantics without creating it or writing token content.
func TestManagedSystemdEnvironmentFileRendering(t *testing.T) {
	t.Setenv("MERGE_TRAIN_GITHUB_TOKEN", "github-token-value")
	base := t.TempDir()
	cases := []struct {
		name     string
		homeName string
		want     string
	}{
		{
			name:     "plain",
			homeName: "home",
			want:     `EnvironmentFile=-<BASE>/home/.config/merge-train/github.env` + "\n",
		},
		{
			name:     "space",
			homeName: "home dir",
			want:     `EnvironmentFile=-<BASE>/home dir/.config/merge-train/github.env` + "\n",
		},
		{
			name:     "percent",
			homeName: "home%p",
			want:     `EnvironmentFile=-<BASE>/home%%p/.config/merge-train/github.env` + "\n",
		},
		{
			name:     "dollar",
			homeName: "home$q",
			want:     `EnvironmentFile=-<BASE>/home$q/.config/merge-train/github.env` + "\n",
		},
		{
			name:     "quotes",
			homeName: `home "q" 's'`,
			want:     `EnvironmentFile=-<BASE>/home "q" 's'/.config/merge-train/github.env` + "\n",
		},
		{
			name:     "backslash",
			homeName: `home \b`,
			want:     `EnvironmentFile=-<BASE>/home \b/.config/merge-train/github.env` + "\n",
		},
		{
			name:     "percent and dollar",
			homeName: "home%p$q",
			want:     `EnvironmentFile=-<BASE>/home%%p$q/.config/merge-train/github.env` + "\n",
		},
		{
			name:     "combined",
			homeName: `home %p$q "q" 's' \b`,
			want:     `EnvironmentFile=-<BASE>/home %%p$q "q" 's' \b/.config/merge-train/github.env` + "\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := filepath.Join(base, tc.homeName)
			res, err := writeManagedConfig(managedTestOptions(home, filepath.Join(home, "demo")))
			if err != nil {
				t.Fatalf("writeManagedConfig: %v", err)
			}
			content, err := os.ReadFile(res.File)
			if err != nil {
				t.Fatalf("read %s: %v", res.File, err)
			}
			text := string(content)
			wantLine := strings.ReplaceAll(tc.want, "<BASE>", base)
			if !strings.Contains(text, wantLine) {
				t.Errorf("unit missing %q:\n%s", wantLine, text)
			}
			if got := strings.Count(text, "EnvironmentFile="); got != 1 {
				t.Errorf("EnvironmentFile count = %d, want 1:\n%s", got, text)
			}
			for _, forbidden := range []string{"MERGE_TRAIN_GITHUB_TOKEN", "github-token-value"} {
				if strings.Contains(text, forbidden) {
					t.Errorf("unit contains %q:\n%s", forbidden, text)
				}
			}
			for _, missing := range []string{
				filepath.Join(home, ".config", "merge-train", "github.env"),
				filepath.Join(home, ".config", "merge-train"),
			} {
				if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("stat %s error = %v, want ErrNotExist", missing, err)
				}
			}
		})
	}
}

// TestManagedReplacesExistingFileAtomically checks that rerunning replaces an existing unit with mode 0644 and no leftover temporary files.
func TestManagedReplacesExistingFileAtomically(t *testing.T) {
	home := t.TempDir()
	opts := managedGoldenOptions(home, "systemd", "linux")
	unit := managedSlug(managedGoldenProjectRoot) + ".service"
	dir := filepath.Join(home, ".config", "systemd", "user")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	path := filepath.Join(dir, unit)
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatalf("write old: %v", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("chmod old: %v", err)
	}
	res, err := writeManagedConfig(opts)
	if err != nil {
		t.Fatalf("writeManagedConfig: %v", err)
	}
	if res.File != path {
		t.Fatalf("file = %q, want %q", res.File, path)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	managedTestAssertSystemdGolden(t, home, got)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Errorf("mode = %o, want 644", info.Mode().Perm())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != unit {
		t.Errorf("dir entries = %v, want only %s", entries, unit)
	}
}

// TestManagedErrorsOnUnwritableTarget checks that unwritable managed target directories fail with managed-config-failed.
func TestManagedErrorsOnUnwritableTarget(t *testing.T) {
	t.Run("launchd permission denied", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permission checks")
		}
		home := t.TempDir()
		opts := managedTestOptions(home, filepath.Join(home, "demo"))
		opts.Daemon = "launchd"
		opts.GOOS = "darwin"
		targetDir := filepath.Join(home, "Library", "LaunchAgents")
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.Chmod(targetDir, 0o555); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(targetDir, 0o755) })
		_, err := writeManagedConfig(opts)
		if err == nil {
			t.Fatal("writeManagedConfig succeeded, want error")
		}
		if id := managedTestIdentifier(err); id != "managed-config-failed" {
			t.Fatalf("identifier = %q, want managed-config-failed (err=%v)", id, err)
		}
		if !strings.HasPrefix(err.Error(), "managed-config-failed: ") {
			t.Errorf("error text %q does not start with identifier", err.Error())
		}
		if !strings.Contains(err.Error(), targetDir) {
			t.Errorf("error text %q does not include path %s", err.Error(), targetDir)
		}
	})

	t.Run("systemd blocked parent", func(t *testing.T) {
		home := t.TempDir()
		opts := managedTestOptions(home, filepath.Join(home, "demo"))
		if err := os.WriteFile(filepath.Join(home, ".config"), []byte("not a directory"), 0o644); err != nil {
			t.Fatalf("write blocker: %v", err)
		}
		_, err := writeManagedConfig(opts)
		if err == nil {
			t.Fatal("writeManagedConfig succeeded, want error")
		}
		if id := managedTestIdentifier(err); id != "managed-config-failed" {
			t.Fatalf("identifier = %q, want managed-config-failed (err=%v)", id, err)
		}
		if !strings.Contains(err.Error(), filepath.Join(home, ".config")) {
			t.Errorf("error text %q does not include blocked path", err.Error())
		}
	})
}

const managedTestPanicHelperEnv = "MERGE_TRAIN_MANAGED_PANIC_HELPER"

// TestManagedSystemdPanicHelperProcess panics in a background goroutine when started as the systemd panic probe child.
func TestManagedSystemdPanicHelperProcess(t *testing.T) {
	if os.Getenv(managedTestPanicHelperEnv) != "1" {
		t.Skip("helper process only")
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_CORE, &syscall.Rlimit{}); err != nil {
		t.Fatalf("set core limit: %v", err)
	}
	go func() { panic("managed systemd panic probe") }()
	select {}
}

func managedTestSystemdUnitEnvironment(t *testing.T, unit string) map[string]string {
	t.Helper()
	values := map[string]string{}
	for _, line := range strings.Split(unit, "\n") {
		if !strings.HasPrefix(line, "Environment=") {
			continue
		}
		assignment := strings.TrimPrefix(line, "Environment=")
		key, value, ok := strings.Cut(assignment, "=")
		if !ok || key == "" {
			t.Fatalf("systemd Environment= assignment %q is not KEY=VALUE", assignment)
		}
		values[key] = value
	}
	return values
}

func managedTestSystemdChildEnv(t *testing.T, unitEnv map[string]string) []string {
	t.Helper()
	overrides := map[string]string{managedTestPanicHelperEnv: "1"}
	for key, value := range unitEnv {
		overrides[key] = value
	}
	var env []string
	for _, entry := range hostTestIsolatedEnv(t, nil) {
		key, _, _ := strings.Cut(entry, "=")
		if key == "GOTRACEBACK" {
			continue
		}
		if _, replaced := overrides[key]; replaced {
			continue
		}
		env = append(env, entry)
	}
	keys := make([]string, 0, len(overrides))
	for key := range overrides {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		env = append(env, key+"="+overrides[key])
	}
	return env
}

// TestManagedSystemdPanicTerminatesBySIGABRT checks the generated unit's Environment= assignments make an unrecovered panic terminate by SIGABRT instead of exit code 2 so systemd restarts it.
func TestManagedSystemdPanicTerminatesBySIGABRT(t *testing.T) {
	home := t.TempDir()
	res, err := writeManagedConfig(managedTestOptions(home, filepath.Join(home, "demo")))
	if err != nil {
		t.Fatalf("writeManagedConfig: %v", err)
	}
	content, err := os.ReadFile(res.File)
	if err != nil {
		t.Fatalf("read %s: %v", res.File, err)
	}
	unitEnv := managedTestSystemdUnitEnvironment(t, string(content))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestManagedSystemdPanicHelperProcess$")
	command.Dir = t.TempDir()
	command.Env = managedTestSystemdChildEnv(t, unitEnv)
	var output bytes.Buffer
	command.Stdout = &output
	command.Stderr = &output
	runErr := command.Run()
	if ctx.Err() != nil {
		t.Fatalf("panic helper process timed out: %v\n%s", ctx.Err(), output.String())
	}
	var exitErr *exec.ExitError
	if !errors.As(runErr, &exitErr) {
		t.Fatalf("panic helper process error = %v, want termination by SIGABRT\n%s", runErr, output.String())
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok {
		t.Fatalf("panic helper process exit status = %T, want syscall.WaitStatus\n%s", exitErr.Sys(), output.String())
	}
	if !status.Signaled() {
		t.Fatalf("panic helper process exited with code %d instead of terminating by SIGABRT\n%s", status.ExitStatus(), output.String())
	}
	if status.Signal() != syscall.SIGABRT {
		t.Fatalf("panic helper process terminated by signal %v, want SIGABRT\n%s", status.Signal(), output.String())
	}
}

// TestManagedUnsupportedDaemon checks that an unsupported daemon kind fails with managed-config-failed.
func TestManagedUnsupportedDaemon(t *testing.T) {
	home := t.TempDir()
	opts := managedTestOptions(home, filepath.Join(home, "demo"))
	opts.Daemon = "bogus"
	_, err := writeManagedConfig(opts)
	if err == nil {
		t.Fatal("writeManagedConfig succeeded, want error")
	}
	if id := managedTestIdentifier(err); id != "managed-config-failed" {
		t.Fatalf("identifier = %q, want managed-config-failed (err=%v)", id, err)
	}
}
