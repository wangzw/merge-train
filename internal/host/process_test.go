package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/version"
)

var (
	hostTestAmbientHome = func() string {
		home, _ := os.UserHomeDir()
		return home
	}()
	hostTestAmbientXDGCacheHome = os.Getenv("XDG_CACHE_HOME")
)

type processTestEnv struct {
	home   string
	xdg    string
	global string
	config string
	env    []string
}

func hostTestEnvValues(t *testing.T, defaults, overrides map[string]string) map[string]string {
	t.Helper()
	base := t.TempDir()
	values := map[string]string{
		"HOME":                      filepath.Join(base, "home"),
		"XDG_CONFIG_HOME":           filepath.Join(base, "xdg"),
		"MERGE_TRAIN_GLOBAL_CONFIG": filepath.Join(base, "global", "config.yaml"),
		"MERGE_TRAIN_CONFIG":        "",
	}
	for key, value := range defaults {
		values[key] = value
	}
	for key, value := range overrides {
		values[key] = value
	}
	if values["HOME"] != "" {
		if err := os.MkdirAll(values["HOME"], 0o755); err != nil {
			t.Fatalf("creating isolated home: %v", err)
		}
	}
	if values["XDG_CONFIG_HOME"] != "" {
		if err := os.MkdirAll(values["XDG_CONFIG_HOME"], 0o755); err != nil {
			t.Fatalf("creating isolated XDG config directory: %v", err)
		}
	}
	return values
}

func hostTestEnvFromValues(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	env := make([]string, 0, len(os.Environ())+len(values))
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if _, replaced := values[key]; replaced {
			continue
		}
		env = append(env, entry)
	}
	for _, key := range keys {
		env = append(env, key+"="+values[key])
	}
	return env
}

func hostTestIsolatedEnv(t *testing.T, overrides map[string]string) []string {
	t.Helper()
	return hostTestEnvFromValues(hostTestEnvValues(t, nil, overrides))
}

func hostTestGoCacheEnv() map[string]string {
	overrides := map[string]string{}
	gocache := os.Getenv("GOCACHE")
	if gocache == "" {
		switch {
		case hostTestAmbientXDGCacheHome != "":
			gocache = filepath.Join(hostTestAmbientXDGCacheHome, "go-build")
		case hostTestAmbientHome != "":
			gocache = filepath.Join(hostTestAmbientHome, ".cache", "go-build")
		}
	}
	if gocache != "" {
		overrides["GOCACHE"] = gocache
	}
	gopath := os.Getenv("GOPATH")
	if gopath == "" && hostTestAmbientHome != "" {
		gopath = filepath.Join(hostTestAmbientHome, "go")
	}
	if gopath != "" {
		overrides["GOPATH"] = gopath
	}
	gomodcache := os.Getenv("GOMODCACHE")
	if gomodcache == "" && gopath != "" {
		gomodcache = filepath.Join(gopath, "pkg", "mod")
	}
	if gomodcache != "" {
		overrides["GOMODCACHE"] = gomodcache
	}
	return overrides
}

func hostTestPoisonEnvironment(t *testing.T) map[string]string {
	t.Helper()
	base := t.TempDir()
	fake := map[string]string{
		"HOME":                      filepath.Join(base, "home"),
		"XDG_CONFIG_HOME":           filepath.Join(base, "xdg"),
		"MERGE_TRAIN_GLOBAL_CONFIG": filepath.Join(base, "global.yaml"),
		"MERGE_TRAIN_CONFIG":        filepath.Join(base, "config.yaml"),
	}
	for _, dir := range []string{fake["HOME"], fake["XDG_CONFIG_HOME"]} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating poison directory: %v", err)
		}
	}
	for key, value := range fake {
		t.Setenv(key, value)
	}
	return fake
}

type processTestResult struct {
	exitCode int
	stdout   string
	stderr   string
}

type processTestProject struct {
	root      string
	paths     runtimePaths
	port      int
	env       processTestEnv
	runDir    string
	githubURL string
	setup     processTestResult
	reserved  []*serveTestReservedPort
}

func (p processTestProject) releaseReservedPorts() {
	for _, reserved := range p.reserved {
		reserved.release()
	}
}

func processTestReserveProjectPort(t *testing.T, project *processTestProject) {
	t.Helper()
	project.reserved = append(project.reserved, processTestReservePortOn(t, project.port))
}

func processTestBuildBinary(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("reading working directory: %v", err)
	}
	var repoRoot string
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			repoRoot = dir
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("locating module root: go.mod not found")
		}
		dir = parent
	}
	binary := filepath.Join(t.TempDir(), "merge-train")
	command := exec.Command("go", "build", "-o", binary, "./cmd/merge-train")
	command.Dir = repoRoot
	command.Env = hostTestIsolatedEnv(t, hostTestGoCacheEnv())
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("building merge-train binary: %v\n%s", err, output)
	}
	return binary
}

func processTestGitProject(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	command := exec.Command("git", "init", "-q", root)
	command.Env = hostTestIsolatedEnv(t, nil)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("initializing git project: %v\n%s", err, output)
	}
	return root
}

func processTestReservePort(t *testing.T) *serveTestReservedPort {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving an ephemeral port: %v", err)
	}
	return serveTestTrackReservedPort(t, listener)
}

func processTestReservePortOn(t *testing.T, port int) *serveTestReservedPort {
	t.Helper()
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("reserving port %d: %v", port, err)
	}
	return serveTestTrackReservedPort(t, listener)
}

func processTestGitHubServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(server.Close)
	return server
}

func processTestNewEnv(t *testing.T, overrides map[string]string) processTestEnv {
	t.Helper()
	values := hostTestEnvValues(t, map[string]string{"MERGE_TRAIN_GITHUB_TOKEN": "test-token"}, overrides)
	return processTestEnv{
		home:   values["HOME"],
		xdg:    values["XDG_CONFIG_HOME"],
		global: values["MERGE_TRAIN_GLOBAL_CONFIG"],
		config: values["MERGE_TRAIN_CONFIG"],
		env:    hostTestEnvFromValues(values),
	}
}

func processTestRun(t *testing.T, binary, dir string, env []string, args ...string) processTestResult {
	t.Helper()
	return processTestRunBeforeStart(t, binary, dir, env, nil, args...)
}

func processTestRunBeforeStart(t *testing.T, binary, dir string, env []string, beforeStart func(), args ...string) processTestResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, binary, args...)
	command.Dir = dir
	command.Env = env
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	if beforeStart != nil {
		beforeStart()
	}
	err := command.Run()
	if ctx.Err() != nil {
		t.Fatalf("command %v timed out (stdout: %s; stderr: %s)", args, stdout.String(), stderr.String())
	}
	code := 0
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("running %v: %v", args, err)
		}
		code = exitErr.ExitCode()
	}
	return processTestResult{exitCode: code, stdout: stdout.String(), stderr: stderr.String()}
}

func processTestReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return data
}

func processTestWriteFile(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating directory for %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

func processTestSetGitHubBaseURL(t *testing.T, configPath, baseURL string) {
	t.Helper()
	data := string(processTestReadFile(t, configPath))
	const defaultLine = "base-url: https://api.github.com"
	if !strings.Contains(data, defaultLine) {
		t.Fatalf("%s does not contain default GitHub base URL", configPath)
	}
	updated := strings.Replace(data, defaultLine, "base-url: "+baseURL, 1)
	if err := os.WriteFile(configPath, []byte(updated), 0o644); err != nil {
		t.Fatalf("updating GitHub base URL in %s: %v", configPath, err)
	}
}

func processTestReplaceInFile(t *testing.T, path, old, replacement string) {
	t.Helper()
	data := string(processTestReadFile(t, path))
	if !strings.Contains(data, old) {
		t.Fatalf("%s does not contain %q", path, old)
	}
	updated := strings.Replace(data, old, replacement, 1)
	if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
		t.Fatalf("updating %s: %v", path, err)
	}
}

func processTestSetupProject(t *testing.T, binary string, extra ...string) processTestProject {
	t.Helper()
	root := processTestGitProject(t)
	env := processTestNewEnv(t, nil)
	server := processTestGitHubServer(t)
	reserved := processTestReservePort(t)
	port := reserved.port
	runDir := t.TempDir()
	args := append([]string{"--project", root, "setup", "--port", strconv.Itoa(port)}, extra...)
	result := processTestRunBeforeStart(t, binary, runDir, env.env, reserved.release, args...)
	if result.exitCode != 0 {
		t.Fatalf("setup failed with exit code %d (stdout: %q; stderr: %q)", result.exitCode, result.stdout, result.stderr)
	}
	reserved = processTestReservePortOn(t, port)
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	processTestSetGitHubBaseURL(t, paths.Config, server.URL)
	return processTestProject{
		root:      root,
		paths:     paths,
		port:      port,
		env:       env,
		runDir:    runDir,
		githubURL: server.URL,
		setup:     result,
		reserved:  []*serveTestReservedPort{reserved},
	}
}

type processTestSyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *processTestSyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *processTestSyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type processTestChild struct {
	cmd     *exec.Cmd
	done    chan struct{}
	mu      sync.Mutex
	waitErr error
	stdout  *processTestSyncBuffer
	stderr  *processTestSyncBuffer
}

func processTestStartServe(t *testing.T, binary string, project processTestProject) *processTestChild {
	t.Helper()
	command := exec.Command(binary, "--project", project.root, "serve")
	command.Dir = project.runDir
	command.Env = project.env.env
	child := &processTestChild{
		cmd:    command,
		done:   make(chan struct{}),
		stdout: &processTestSyncBuffer{},
		stderr: &processTestSyncBuffer{},
	}
	command.Stdout = child.stdout
	command.Stderr = child.stderr
	project.releaseReservedPorts()
	if err := command.Start(); err != nil {
		t.Fatalf("starting serve process: %v", err)
	}
	go func() {
		err := command.Wait()
		child.mu.Lock()
		child.waitErr = err
		child.mu.Unlock()
		close(child.done)
	}()
	t.Cleanup(child.stop)
	return child
}

func (c *processTestChild) stop() {
	select {
	case <-c.done:
		return
	default:
	}
	_ = c.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-c.done:
	case <-time.After(5 * time.Second):
		_ = c.cmd.Process.Kill()
		<-c.done
	}
}

func (c *processTestChild) result() (error, bool) {
	select {
	case <-c.done:
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.waitErr, true
	default:
		return nil, false
	}
}

func (c *processTestChild) wait(t *testing.T, timeout time.Duration) error {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-c.done:
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.waitErr
	case <-timer.C:
		t.Fatalf("timed out after %s waiting for serve to exit (stderr: %s)", timeout, c.stderr.String())
		return nil
	}
}

func (c *processTestChild) exitCode() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waitErr == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(c.waitErr, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}

func (c *processTestChild) output() string {
	return c.stderr.String()
}

func processTestWaitRuntime(t *testing.T, child *processTestChild, path string) []byte {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if err, exited := child.result(); exited {
			t.Fatalf("serve exited before runtime record appeared: %v (stderr: %s)", err, child.output())
		}
		data, err := os.ReadFile(path)
		if err == nil && json.Valid(data) {
			return data
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for runtime record %s (stderr: %s)", path, child.output())
	return nil
}

func processTestWaitHTTP(t *testing.T, child *processTestChild, url string) (int, []byte) {
	t.Helper()
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(20 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		if err, exited := child.result(); exited {
			t.Fatalf("serve exited before %s answered: %v (stderr: %s)", url, err, child.output())
		}
		resp, err := client.Get(url)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr == nil && resp.StatusCode == http.StatusOK {
				return resp.StatusCode, body
			}
			if readErr != nil {
				lastErr = readErr
			} else {
				lastErr = fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			}
		} else {
			lastErr = err
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s: %v (stderr: %s)", url, lastErr, child.output())
	return 0, nil
}

func processTestHTTPGet(t *testing.T, url string) (int, []byte) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading response from %s: %v", url, err)
	}
	return resp.StatusCode, body
}

func processTestSignalAndWait(t *testing.T, child *processTestChild) {
	t.Helper()
	if err := child.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM to serve process: %v", err)
	}
	if err := child.wait(t, 15*time.Second); err != nil {
		t.Fatalf("serve exited with error after SIGTERM: %v (stderr: %s)", err, child.output())
	}
	if code := child.exitCode(); code != 0 {
		t.Fatalf("serve exit code = %d, want 0 (stderr: %s)", code, child.output())
	}
}

func processTestRequireMissing(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat %s error = %v, want not exist", path, err)
	}
}

func processTestRequireDir(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", path)
	}
}

func processTestRequireFile(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if info.IsDir() {
		t.Fatalf("%s is a directory", path)
	}
}

func processTestRequireSuccess(t *testing.T, label string, result processTestResult) {
	t.Helper()
	if result.exitCode != 0 {
		t.Fatalf("%s exit code = %d, want 0 (stdout: %q; stderr: %q)", label, result.exitCode, result.stdout, result.stderr)
	}
}

func processTestAcquireLockAfterShutdown(t *testing.T, paths runtimePaths) {
	t.Helper()
	handle, err := acquireLock(paths, lockHolder{
		PID:       os.Getpid(),
		Project:   paths.Root,
		StartedAt: time.Now().UTC().Format(time.RFC3339),
		Version:   version.Version,
	})
	if err != nil {
		t.Fatalf("acquiring daemon lock after serve shutdown: %v", err)
	}
	if err := handle.release(); err != nil {
		t.Fatalf("releasing daemon lock after serve shutdown: %v", err)
	}
}

// TestProcessHost checks the built binary's CLI, setup, serve, migrate, and error behaviour in isolated processes.
func TestProcessHost(t *testing.T) {
	binary := processTestBuildBinary(t)
	t.Run("version", func(t *testing.T) { processTestVersion(t, binary) })
	t.Run("setup", func(t *testing.T) { processTestSetup(t, binary) })
	t.Run("flag placement", func(t *testing.T) { processTestFlagPlacement(t, binary) })
	t.Run("serve lifecycle", func(t *testing.T) { processTestServeLifecycle(t, binary) })
	t.Run("lock held", func(t *testing.T) { processTestLockHeld(t, binary) })
	t.Run("migrate", func(t *testing.T) { processTestMigrate(t, binary) })
	t.Run("config error", func(t *testing.T) { processTestConfigError(t, binary) })
	t.Run("not a project", func(t *testing.T) { processTestNotAProject(t, binary) })
}

// TestProcessSetupPortReservation checks a setup project keeps its port reserved after setup.
func TestProcessSetupPortReservation(t *testing.T) {
	binary := processTestBuildBinary(t)
	project := processTestSetupProject(t, binary)
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", project.port))
	if err == nil {
		_ = listener.Close()
		t.Fatalf("127.0.0.1:%d was free after setup, want a held reservation", project.port)
	}
}

func processTestVersion(t *testing.T, binary string) {
	env := processTestNewEnv(t, nil)
	dir := t.TempDir()
	result := processTestRun(t, binary, dir, env.env, "version")
	if result.exitCode != 0 {
		t.Fatalf("version exit code = %d, want 0 (stderr: %q)", result.exitCode, result.stderr)
	}
	if want := "merge-train " + version.Version + "\n"; result.stdout != want {
		t.Errorf("version stdout = %q, want %q", result.stdout, want)
	}
	if result.stderr != "" {
		t.Errorf("version stderr = %q, want empty", result.stderr)
	}
	processTestRequireMissing(t, filepath.Join(dir, ".merge-train"))
}

func processTestSetup(t *testing.T, binary string) {
	t.Run("layout and idempotence", func(t *testing.T) {
		root := processTestGitProject(t)
		env := processTestNewEnv(t, nil)
		server := processTestGitHubServer(t)
		reserved := processTestReservePort(t)
		port := reserved.port
		runDir := t.TempDir()
		paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		args := []string{"--project", root, "setup", "--port", strconv.Itoa(port)}

		result := processTestRunBeforeStart(t, binary, runDir, env.env, reserved.release, args...)
		processTestRequireSuccess(t, "setup", result)
		reserved = processTestReservePortOn(t, port)
		if result.stdout != "" {
			t.Errorf("setup stdout = %q, want empty", result.stdout)
		}
		for _, dir := range []string{paths.Dir, paths.Logs, paths.Backups, paths.Tmp, paths.Worktrees} {
			processTestRequireDir(t, dir)
		}
		for _, file := range []string{paths.Config, paths.Database, paths.Fingerprint, paths.Lock, paths.MCP} {
			processTestRequireFile(t, file)
		}
		processTestRequireMissing(t, paths.Runtime)
		if got := string(processTestReadFile(t, filepath.Join(paths.Dir, ".gitignore"))); got != "*\n!.gitignore\n" {
			t.Errorf(".gitignore = %q, want %q", got, "*\n!.gitignore\n")
		}
		if backups := setupTestBackupNames(t, paths.Backups); len(backups) != 0 {
			t.Errorf("backups = %v, want none", backups)
		}

		golden := hostCfgTestGolden(t)
		wantConfig := bytes.Replace(golden, []byte("127.0.0.1:41731"), []byte(fmt.Sprintf("127.0.0.1:%d", port)), 1)
		if got := processTestReadFile(t, paths.Config); !bytes.Equal(got, wantConfig) {
			t.Errorf("config =\n%s\nwant template:\n%s", got, wantConfig)
		}

		fingerprint, exists, err := readFingerprint(paths.Fingerprint)
		if err != nil {
			t.Fatalf("readFingerprint: %v", err)
		}
		if !exists || !regexp.MustCompile(`^sha256:[0-9a-f]{64}$`).MatchString(fingerprint) {
			t.Fatalf("fingerprint = %q (exists %v), want sha256 hex", fingerprint, exists)
		}
		if want := setupTestExpectedFingerprint(t); fingerprint != want {
			t.Errorf("fingerprint = %q, want %q", fingerprint, want)
		}
		if got := string(processTestReadFile(t, paths.Fingerprint)); got != fingerprint+"\n" {
			t.Errorf("fingerprint file = %q, want single line with newline", got)
		}
		setupTestRequireTrainTables(t, paths.Database)
		entry := setupTestMCPEntry(t, paths.MCP)
		if want := (mcpServerEntry{Type: "http", URL: fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port)}); entry != want {
			t.Errorf(".mcp.json entry = %+v, want %+v", entry, want)
		}

		processTestSetGitHubBaseURL(t, paths.Config, server.URL)
		configBefore := processTestReadFile(t, paths.Config)
		configInfoBefore, err := os.Stat(paths.Config)
		if err != nil {
			t.Fatalf("stat config: %v", err)
		}
		mcpBefore := processTestReadFile(t, paths.MCP)
		mcpInfoBefore, err := os.Stat(paths.MCP)
		if err != nil {
			t.Fatalf("stat .mcp.json: %v", err)
		}
		recordsBefore := setupTestMigrationRecords(t, paths.Database)
		time.Sleep(20 * time.Millisecond)

		again := processTestRunBeforeStart(t, binary, runDir, env.env, reserved.release, args...)
		processTestRequireSuccess(t, "second setup", again)
		if again.stdout != "" {
			t.Errorf("second setup stdout = %q, want empty", again.stdout)
		}
		if got := processTestReadFile(t, paths.Config); !bytes.Equal(got, configBefore) {
			t.Errorf("config changed on second setup")
		}
		configInfoAfter, err := os.Stat(paths.Config)
		if err != nil {
			t.Fatalf("stat config after second setup: %v", err)
		}
		if !os.SameFile(configInfoBefore, configInfoAfter) || !configInfoBefore.ModTime().Equal(configInfoAfter.ModTime()) {
			t.Errorf("config was rewritten on second setup")
		}
		if got := processTestReadFile(t, paths.MCP); !bytes.Equal(got, mcpBefore) {
			t.Errorf(".mcp.json changed on second setup")
		}
		mcpInfoAfter, err := os.Stat(paths.MCP)
		if err != nil {
			t.Fatalf("stat .mcp.json after second setup: %v", err)
		}
		if !os.SameFile(mcpInfoBefore, mcpInfoAfter) || !mcpInfoBefore.ModTime().Equal(mcpInfoAfter.ModTime()) {
			t.Errorf(".mcp.json was rewritten on second setup")
		}
		if recordsAfter := setupTestMigrationRecords(t, paths.Database); !reflect.DeepEqual(recordsBefore, recordsAfter) {
			t.Errorf("migration records changed on second setup:\nbefore: %+v\nafter: %+v", recordsBefore, recordsAfter)
		}
		if got, _, err := readFingerprint(paths.Fingerprint); err != nil || got != fingerprint {
			t.Errorf("fingerprint after second setup = %q (err %v), want %q", got, err, fingerprint)
		}
		if backups := setupTestBackupNames(t, paths.Backups); len(backups) != 0 {
			t.Errorf("backups after second setup = %v, want none", backups)
		}
	})

	t.Run("mcp false leaves existing file", func(t *testing.T) {
		root := processTestGitProject(t)
		env := processTestNewEnv(t, nil)
		reserved := processTestReservePort(t)
		port := reserved.port
		paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		existing := []byte("{\"mcpServers\": [broken\n")
		processTestWriteFile(t, paths.MCP, existing, 0o644)
		infoBefore, err := os.Stat(paths.MCP)
		if err != nil {
			t.Fatalf("stat .mcp.json: %v", err)
		}

		result := processTestRunBeforeStart(t, binary, t.TempDir(), env.env, reserved.release,
			"--project", root, "setup", "--port", strconv.Itoa(port), "--mcp=false")
		processTestRequireSuccess(t, "setup --mcp=false", result)
		if result.stdout != "" {
			t.Errorf("setup stdout = %q, want empty", result.stdout)
		}
		if got := processTestReadFile(t, paths.MCP); !bytes.Equal(got, existing) {
			t.Errorf(".mcp.json = %q, want unchanged %q", got, existing)
		}
		infoAfter, err := os.Stat(paths.MCP)
		if err != nil {
			t.Fatalf("stat .mcp.json after setup: %v", err)
		}
		if !os.SameFile(infoBefore, infoAfter) || !infoBefore.ModTime().Equal(infoAfter.ModTime()) {
			t.Errorf(".mcp.json was rewritten under --mcp=false")
		}
		processTestRequireFile(t, paths.Config)
		processTestRequireFile(t, paths.Database)
		processTestRequireFile(t, paths.Fingerprint)
		setupTestRequireTrainTables(t, paths.Database)
	})

	t.Run("daemon managed config", func(t *testing.T) {
		daemon := "systemd"
		if runtime.GOOS == "darwin" {
			daemon = "launchd"
		}
		project := processTestSetupProject(t, binary, "--daemon", daemon)
		if got := string(processTestReadFile(t, project.paths.Config)); !strings.Contains(got, "daemon: "+daemon+"\n") {
			t.Errorf("config missing daemon %q:\n%s", daemon, got)
		}

		var managedPath string
		var loadCommand, unloadCommand string
		slug := managedSlug(project.root)
		switch daemon {
		case "systemd":
			unit := slug + ".service"
			managedPath = filepath.Join(project.env.home, ".config", "systemd", "user", unit)
			loadCommand = "systemctl --user enable --now " + unit
			unloadCommand = "systemctl --user disable --now " + unit
			if !strings.Contains(project.setup.stdout, "systemctl --user daemon-reload") {
				t.Errorf("stdout = %q, missing daemon-reload", project.setup.stdout)
			}
		case "launchd":
			label := "com.merge-train." + slug
			managedPath = filepath.Join(project.env.home, "Library", "LaunchAgents", label+".plist")
			loadCommand = fmt.Sprintf("launchctl bootstrap gui/%d ", os.Getuid())
			unloadCommand = fmt.Sprintf("launchctl bootout gui/%d ", os.Getuid())
		}
		info, err := os.Stat(managedPath)
		if err != nil {
			t.Fatalf("stat managed config %s: %v", managedPath, err)
		}
		if info.Mode().Perm() != 0o644 {
			t.Errorf("managed config mode = %o, want 0644", info.Mode().Perm())
		}
		content := string(processTestReadFile(t, managedPath))
		for _, fragment := range []string{
			binary,
			project.root,
			project.paths.Config,
			"serve",
			filepath.Join(project.paths.Logs, "daemon.out.log"),
			filepath.Join(project.paths.Logs, "daemon.err.log"),
		} {
			if !strings.Contains(content, fragment) {
				t.Errorf("managed config missing %q:\n%s", fragment, content)
			}
		}
		if !strings.Contains(project.setup.stdout, loadCommand) {
			t.Errorf("stdout = %q, missing load command %q", project.setup.stdout, loadCommand)
		}
		if !strings.Contains(project.setup.stdout, unloadCommand) {
			t.Errorf("stdout = %q, missing unload command %q", project.setup.stdout, unloadCommand)
		}
		if strings.Index(project.setup.stdout, loadCommand) > strings.Index(project.setup.stdout, unloadCommand) {
			t.Errorf("stdout prints unload before load:\n%s", project.setup.stdout)
		}
	})

	t.Run("global config from xdg config home", func(t *testing.T) {
		root := processTestGitProject(t)
		reserved := processTestReservePort(t)
		port := reserved.port
		env := processTestNewEnv(t, map[string]string{"MERGE_TRAIN_GLOBAL_CONFIG": ""})
		globalPath := filepath.Join(env.xdg, "merge-train", "config.yaml")
		processTestWriteFile(t, globalPath, []byte(fmt.Sprintf(
			"host:\n  port-range: \"%d-%d\"\n  backup-keep: 4\n  daemon: none\n  mcp-client-name: xdg-client\n",
			port, port)), 0o644)

		result := processTestRunBeforeStart(t, binary, t.TempDir(), env.env, reserved.release, "--project", root, "setup")
		processTestRequireSuccess(t, "setup with xdg global config", result)
		paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		configText := string(processTestReadFile(t, paths.Config))
		for _, fragment := range []string{
			fmt.Sprintf("address: 127.0.0.1:%d", port),
			"backup-keep: 4",
			"mcp-client-name: xdg-client",
		} {
			if !strings.Contains(configText, fragment) {
				t.Errorf("config missing %q:\n%s", fragment, configText)
			}
		}
		entry, ok := setupTestMCPEntryForClient(t, paths.MCP, "xdg-client")
		if !ok || entry.URL != fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port) {
			t.Errorf("MCP entry = %+v (present %v), want xdg-client URL on port %d", entry, ok, port)
		}
	})

	t.Run("global config from home fallback", func(t *testing.T) {
		root := processTestGitProject(t)
		reserved := processTestReservePort(t)
		port := reserved.port
		env := processTestNewEnv(t, map[string]string{
			"MERGE_TRAIN_GLOBAL_CONFIG": "",
			"XDG_CONFIG_HOME":           "",
		})
		globalPath := filepath.Join(env.home, ".config", "merge-train", "config.yaml")
		processTestWriteFile(t, globalPath, []byte(fmt.Sprintf(
			"host:\n  port-range: \"%d-%d\"\n  backup-keep: 6\n  daemon: none\n  mcp-client-name: home-client\n",
			port, port)), 0o644)

		result := processTestRunBeforeStart(t, binary, t.TempDir(), env.env, reserved.release, "--project", root, "setup")
		processTestRequireSuccess(t, "setup with home global config", result)
		paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		configText := string(processTestReadFile(t, paths.Config))
		for _, fragment := range []string{
			fmt.Sprintf("address: 127.0.0.1:%d", port),
			"backup-keep: 6",
			"mcp-client-name: home-client",
		} {
			if !strings.Contains(configText, fragment) {
				t.Errorf("config missing %q:\n%s", fragment, configText)
			}
		}
		entry, ok := setupTestMCPEntryForClient(t, paths.MCP, "home-client")
		if !ok || entry.URL != fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port) {
			t.Errorf("MCP entry = %+v (present %v), want home-client URL on port %d", entry, ok, port)
		}
	})

	t.Run("global config relative to invocation directory", func(t *testing.T) {
		root := processTestGitProject(t)
		runDir := t.TempDir()
		reserved := processTestReservePort(t)
		port := reserved.port
		globalPath := filepath.Join(runDir, "global.yaml")
		processTestWriteFile(t, globalPath, []byte(fmt.Sprintf(
			"host:\n  port-range: \"%d-%d\"\n  backup-keep: 3\n  daemon: none\n  mcp-client-name: global-client\n",
			port, port)), 0o644)
		env := processTestNewEnv(t, map[string]string{"MERGE_TRAIN_GLOBAL_CONFIG": "global.yaml"})

		result := processTestRunBeforeStart(t, binary, runDir, env.env, reserved.release, "--project", root, "setup")
		processTestRequireSuccess(t, "setup with global config", result)
		paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
		configText := string(processTestReadFile(t, paths.Config))
		for _, fragment := range []string{
			fmt.Sprintf("address: 127.0.0.1:%d", port),
			"backup-keep: 3",
			"mcp-client-name: global-client",
		} {
			if !strings.Contains(configText, fragment) {
				t.Errorf("config missing %q:\n%s", fragment, configText)
			}
		}
		entry, ok := setupTestMCPEntryForClient(t, paths.MCP, "global-client")
		if !ok || entry.URL != fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port) {
			t.Errorf("MCP entry = %+v (present %v), want global-client URL on port %d", entry, ok, port)
		}
	})
}

// TestProcessHelpersIsolateEnvironment checks process test git and build helpers ignore inherited user configuration paths.
func TestProcessHelpersIsolateEnvironment(t *testing.T) {
	t.Run("git project", func(t *testing.T) {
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
		root := processTestGitProject(t)
		if info, err := os.Stat(filepath.Join(root, ".git")); err != nil || !info.IsDir() {
			t.Fatalf("git project .git = (%v, %v), want directory", info, err)
		}
	})

	t.Run("build binary", func(t *testing.T) {
		fake := hostTestPoisonEnvironment(t)
		blocker := filepath.Join(t.TempDir(), "blocker")
		if err := os.WriteFile(blocker, []byte("not a directory"), 0o600); err != nil {
			t.Fatalf("writing cache blocker: %v", err)
		}
		goEnv := fmt.Sprintf("GOCACHE=%s\nGOPATH=%s\nGOMODCACHE=%s\n",
			filepath.Join(blocker, "cache"),
			filepath.Join(blocker, "go"),
			filepath.Join(blocker, "mod"),
		)
		for _, path := range []string{
			filepath.Join(fake["HOME"], ".config", "go", "env"),
			filepath.Join(fake["XDG_CONFIG_HOME"], "go", "env"),
		} {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatalf("creating go env directory: %v", err)
			}
			if err := os.WriteFile(path, []byte(goEnv), 0o644); err != nil {
				t.Fatalf("writing poisoned go env %s: %v", path, err)
			}
		}
		binary := processTestBuildBinary(t)
		if info, err := os.Stat(binary); err != nil || info.IsDir() {
			t.Fatalf("built binary %s stat = (%v, %v), want file", binary, info, err)
		}
	})
}

func processTestFlagPlacement(t *testing.T, binary string) {
	cases := []struct {
		name       string
		env        func(root string) map[string]string
		args       func(root string, port int, absConfig string) []string
		wantConfig func(root, absConfig string) string
		forbid     func(root, absConfig string) string
	}{
		{
			name: "flags before verb",
			env:  func(string) map[string]string { return nil },
			args: func(root string, port int, _ string) []string {
				return []string{
					"--project", root,
					"--config", filepath.Join("conf", "custom.yaml"),
					"setup", "--port", strconv.Itoa(port), "--mcp=false",
				}
			},
			wantConfig: func(root, _ string) string { return filepath.Join(root, "conf", "custom.yaml") },
			forbid:     func(root, _ string) string { return filepath.Join(root, ".merge-train", "config.yaml") },
		},
		{
			name: "flags after verb",
			env:  func(string) map[string]string { return nil },
			args: func(root string, port int, absConfig string) []string {
				return []string{
					"setup",
					"--project", root,
					"--port", strconv.Itoa(port),
					"--config", absConfig,
					"--mcp=false",
				}
			},
			wantConfig: func(_, absConfig string) string { return absConfig },
			forbid:     func(root, _ string) string { return filepath.Join(root, ".merge-train", "config.yaml") },
		},
		{
			name: "environment config path",
			env: func(root string) map[string]string {
				return map[string]string{"MERGE_TRAIN_CONFIG": filepath.Join(root, "env-config.yaml")}
			},
			args: func(root string, port int, _ string) []string {
				return []string{"--project", root, "setup", "--port", strconv.Itoa(port), "--mcp=false"}
			},
			wantConfig: func(root, _ string) string { return filepath.Join(root, "env-config.yaml") },
			forbid:     func(root, _ string) string { return filepath.Join(root, ".merge-train", "config.yaml") },
		},
		{
			name: "flag overrides environment config path",
			env: func(root string) map[string]string {
				return map[string]string{"MERGE_TRAIN_CONFIG": filepath.Join(root, "env-config.yaml")}
			},
			args: func(root string, port int, absConfig string) []string {
				return []string{"--project", root, "setup", "--port", strconv.Itoa(port), "--config", absConfig, "--mcp=false"}
			},
			wantConfig: func(_, absConfig string) string { return absConfig },
			forbid:     func(root, _ string) string { return filepath.Join(root, "env-config.yaml") },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := processTestGitProject(t)
			reserved := processTestReservePort(t)
			port := reserved.port
			absConfig := filepath.Join(root, "alt", "config.yaml")
			env := processTestNewEnv(t, tc.env(root))
			result := processTestRunBeforeStart(t, binary, t.TempDir(), env.env, reserved.release, tc.args(root, port, absConfig)...)
			processTestRequireSuccess(t, tc.name, result)
			if result.stdout != "" {
				t.Errorf("stdout = %q, want empty", result.stdout)
			}
			configPath := tc.wantConfig(root, absConfig)
			configData := processTestReadFile(t, configPath)
			if !strings.Contains(string(configData), fmt.Sprintf("address: 127.0.0.1:%d", port)) {
				t.Errorf("config %s missing port %d:\n%s", configPath, port, configData)
			}
			processTestRequireMissing(t, tc.forbid(root, absConfig))
			processTestRequireFile(t, filepath.Join(root, ".merge-train", "state.db"))
			processTestRequireFile(t, filepath.Join(root, ".merge-train", "schema.fingerprint"))
			processTestRequireMissing(t, filepath.Join(root, ".mcp.json"))
		})
	}
}

func processTestServeLifecycle(t *testing.T, binary string) {
	project := processTestSetupProject(t, binary)
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", project.port)

	child := processTestStartServe(t, binary, project)
	rawRuntime := processTestWaitRuntime(t, child, project.paths.Runtime)
	var record runtimeRecord
	if err := json.Unmarshal(rawRuntime, &record); err != nil {
		t.Fatalf("decoding runtime record: %v", err)
	}
	wantAddress := fmt.Sprintf("127.0.0.1:%d", project.port)
	if record.PID != child.cmd.Process.Pid {
		t.Errorf("runtime pid = %d, want %d", record.PID, child.cmd.Process.Pid)
	}
	if record.Project != project.root {
		t.Errorf("runtime project = %q, want %q", record.Project, project.root)
	}
	if record.Address != wantAddress {
		t.Errorf("runtime address = %q, want %q", record.Address, wantAddress)
	}
	if want := "http://" + wantAddress + "/mcp/train"; record.MCPURL != want {
		t.Errorf("runtime mcp_url = %q, want %q", record.MCPURL, want)
	}
	if record.Version != version.Version {
		t.Errorf("runtime version = %q, want %q", record.Version, version.Version)
	}
	if startedAt, err := time.Parse(time.RFC3339, record.StartedAt); err != nil {
		t.Errorf("runtime started_at %q: %v", record.StartedAt, err)
	} else if !strings.HasSuffix(record.StartedAt, "Z") || startedAt.Location() != time.UTC {
		t.Errorf("runtime started_at %q is not UTC RFC3339", record.StartedAt)
	}

	status, healthBody := processTestWaitHTTP(t, child, baseURL+"/health")
	if status != http.StatusOK || !strings.Contains(string(healthBody), `"ok"`) {
		t.Fatalf("/health = %d %s, want 200 ok", status, healthBody)
	}
	processTestRequireFile(t, project.paths.Runtime)

	status, readyBody := processTestHTTPGet(t, baseURL+"/ready")
	if status != http.StatusOK || !strings.Contains(string(readyBody), `"ready"`) {
		t.Fatalf("/ready = %d %s, want 200 ready", status, readyBody)
	}
	processTestRequireFile(t, project.paths.Runtime)

	status, document := processTestHTTPGet(t, baseURL+"/openapi.json")
	if status != http.StatusOK {
		t.Fatalf("/openapi.json = %d, want 200: %s", status, document)
	}
	var doc struct {
		Paths      map[string]json.RawMessage `json:"paths"`
		Components struct {
			Schemas map[string]json.RawMessage `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(document, &doc); err != nil {
		t.Fatalf("decoding /openapi.json: %v", err)
	}
	for _, path := range []string{"/api/v1/trains/{target}/status", "/api/v1/observe/trains"} {
		if _, ok := doc.Paths[path]; !ok {
			t.Errorf("/openapi.json missing path %q", path)
		}
	}
	if len(doc.Components.Schemas["Problem"]) == 0 {
		t.Error("/openapi.json missing shared Problem schema")
	}

	lockData := processTestReadFile(t, project.paths.Lock)
	var holder lockHolder
	if err := json.Unmarshal(lockData, &holder); err != nil {
		t.Fatalf("decoding lock holder: %v", err)
	}
	if holder.PID != child.cmd.Process.Pid || holder.Address != wantAddress || holder.Config != project.paths.Config {
		t.Errorf("lock holder = %+v", holder)
	}

	processTestSignalAndWait(t, child)
	processTestReserveProjectPort(t, &project)
	processTestRequireMissing(t, project.paths.Runtime)
	processTestAcquireLockAfterShutdown(t, project.paths)
	logData, err := os.ReadFile(filepath.Join(project.paths.Logs, "daemon.log"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reading daemon log: %v", err)
	}
	if strings.Contains(string(logData), "export backend") {
		t.Errorf("unconfigured observability produced a warning: %s", logData)
	}

	second := processTestStartServe(t, binary, project)
	processTestWaitRuntime(t, second, project.paths.Runtime)
	status, body := processTestWaitHTTP(t, second, baseURL+"/health")
	if status != http.StatusOK || !strings.Contains(string(body), `"ok"`) {
		t.Fatalf("restarted /health = %d %s, want 200 ok", status, body)
	}
	processTestSignalAndWait(t, second)
	processTestRequireMissing(t, project.paths.Runtime)
	processTestAcquireLockAfterShutdown(t, project.paths)
}

func processTestLockHeld(t *testing.T, binary string) {
	project := processTestSetupProject(t, binary)
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", project.port)

	child := processTestStartServe(t, binary, project)
	processTestWaitRuntime(t, child, project.paths.Runtime)
	processTestWaitHTTP(t, child, baseURL+"/health")

	configBefore := processTestReadFile(t, project.paths.Config)
	lockBefore := processTestReadFile(t, project.paths.Lock)

	serveResult := processTestRun(t, binary, project.runDir, project.env.env, "--project", project.root, "serve")
	if serveResult.exitCode != 1 {
		t.Fatalf("second serve exit code = %d, want 1 (stdout: %q; stderr: %q)", serveResult.exitCode, serveResult.stdout, serveResult.stderr)
	}
	if !strings.Contains(serveResult.stderr, "lock-held:") || !strings.Contains(serveResult.stderr, fmt.Sprintf("pid %d", child.cmd.Process.Pid)) {
		t.Errorf("second serve stderr = %q, want lock-held naming pid %d", serveResult.stderr, child.cmd.Process.Pid)
	}
	if serveResult.stdout != "" {
		t.Errorf("second serve stdout = %q, want empty", serveResult.stdout)
	}
	if got := processTestReadFile(t, project.paths.Config); !bytes.Equal(got, configBefore) {
		t.Errorf("second serve changed config")
	}
	if got := processTestReadFile(t, project.paths.Lock); !bytes.Equal(got, lockBefore) {
		t.Errorf("second serve changed lock file")
	}

	migrateResult := processTestRun(t, binary, project.runDir, project.env.env, "--project", project.root, "migrate")
	if migrateResult.exitCode != 1 {
		t.Fatalf("migrate with running instance exit code = %d, want 1 (stdout: %q; stderr: %q)", migrateResult.exitCode, migrateResult.stdout, migrateResult.stderr)
	}
	if !strings.Contains(migrateResult.stderr, "lock-held:") {
		t.Errorf("migrate stderr = %q, want lock-held", migrateResult.stderr)
	}
	if migrateResult.stdout != "" {
		t.Errorf("migrate stdout = %q, want empty", migrateResult.stdout)
	}
	if got := processTestReadFile(t, project.paths.Config); !bytes.Equal(got, configBefore) {
		t.Errorf("migrate changed config while lock held")
	}
	if got := processTestReadFile(t, project.paths.Lock); !bytes.Equal(got, lockBefore) {
		t.Errorf("migrate changed lock file while lock held")
	}

	processTestSignalAndWait(t, child)
	processTestRequireMissing(t, project.paths.Runtime)
}

func processTestMigrate(t *testing.T, binary string) {
	t.Run("occupied configured port", func(t *testing.T) {
		project := processTestSetupProject(t, binary)
		project.releaseReservedPorts()
		listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", project.port))
		if err != nil {
			t.Fatalf("occupying configured port %d: %v", project.port, err)
		}
		defer listener.Close()
		configBefore := processTestReadFile(t, project.paths.Config)

		result := processTestRun(t, binary, project.runDir, project.env.env, "--project", project.root, "migrate")
		processTestRequireSuccess(t, "migrate", result)
		if result.stdout != "" {
			t.Errorf("migrate stdout = %q, want empty", result.stdout)
		}
		if got := processTestReadFile(t, project.paths.Config); !bytes.Equal(got, configBefore) {
			t.Errorf("migrate changed config")
		}
		processTestRequireMissing(t, project.paths.Runtime)
		setupTestRequireTrainTables(t, project.paths.Database)
		processTestRequireFile(t, project.paths.Fingerprint)
		processTestAcquireLockAfterShutdown(t, project.paths)
	})

	t.Run("fingerprint change triggers backup and retention", func(t *testing.T) {
		project := processTestSetupProject(t, binary)
		processTestReplaceInFile(t, project.paths.Config, "  backup-keep: 5\n", "  backup-keep: 2\n")
		oldNames := []string{
			"state-20000101T000000Z.db",
			"state-20000102T000000Z.db",
			"state-20000103T000000Z.db",
		}
		for _, name := range oldNames {
			processTestWriteFile(t, filepath.Join(project.paths.Backups, name), []byte("old backup"), 0o600)
		}
		oldFingerprint := "sha256:" + strings.Repeat("0", 64)
		if err := os.WriteFile(project.paths.Fingerprint, []byte(oldFingerprint+"\n"), 0o644); err != nil {
			t.Fatalf("writing changed fingerprint: %v", err)
		}

		result := processTestRun(t, binary, project.runDir, project.env.env, "--project", project.root, "migrate")
		processTestRequireSuccess(t, "migrate backup", result)
		if result.stdout != "" {
			t.Errorf("migrate stdout = %q, want empty", result.stdout)
		}
		backups := setupTestBackupNames(t, project.paths.Backups)
		if len(backups) != 2 {
			t.Fatalf("backups = %v, want exactly two after retention", backups)
		}
		newestOld := oldNames[len(oldNames)-1]
		var newName string
		retainedOld := false
		for _, name := range backups {
			if name == newestOld {
				retainedOld = true
				continue
			}
			newName = name
		}
		if !retainedOld {
			t.Errorf("backups = %v, want newest old backup %q retained", backups, newestOld)
		}
		if newName == "" {
			t.Fatalf("backups = %v, want a new backup besides %q", backups, newestOld)
		}
		if !regexp.MustCompile(`^state-\d{8}T\d{6}Z\.db$`).MatchString(newName) {
			t.Errorf("new backup name = %q, want state-<UTC>.db", newName)
		}
		newPath := filepath.Join(project.paths.Backups, newName)
		info, err := os.Stat(newPath)
		if err != nil {
			t.Fatalf("stat new backup: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("new backup mode = %o, want 0600", info.Mode().Perm())
		}
		setupTestRequireTrainTables(t, newPath)
		for _, removed := range oldNames[:2] {
			processTestRequireMissing(t, filepath.Join(project.paths.Backups, removed))
		}
		fingerprint, exists, err := readFingerprint(project.paths.Fingerprint)
		if err != nil {
			t.Fatalf("readFingerprint: %v", err)
		}
		if !exists || fingerprint == oldFingerprint || fingerprint != setupTestExpectedFingerprint(t) {
			t.Errorf("fingerprint = %q (exists %v), want current computed fingerprint", fingerprint, exists)
		}
	})
}

func processTestConfigError(t *testing.T, binary string) {
	project := processTestSetupProject(t, binary)
	processTestReplaceInFile(t, project.paths.Config, "drain-timeout: 40s", "drain-timeout: 30s")

	result := processTestRun(t, binary, project.runDir, project.env.env, "--project", project.root, "serve")
	if result.exitCode != 2 {
		t.Fatalf("config error exit code = %d, want 2 (stdout: %q; stderr: %q)", result.exitCode, result.stdout, result.stderr)
	}
	if result.stdout != "" {
		t.Errorf("config error stdout = %q, want empty", result.stdout)
	}
	for _, fragment := range []string{
		"config-error:",
		"http.listeners.loopback.drain-timeout",
		"30s",
	} {
		if !strings.Contains(result.stderr, fragment) {
			t.Errorf("config error stderr = %q, missing %q", result.stderr, fragment)
		}
	}
	processTestRequireMissing(t, project.paths.Runtime)
	processTestAcquireLockAfterShutdown(t, project.paths)
}

func processTestNotAProject(t *testing.T, binary string) {
	env := processTestNewEnv(t, nil)

	t.Run("working directory", func(t *testing.T) {
		dir := t.TempDir()
		result := processTestRun(t, binary, dir, env.env, "setup")
		if result.exitCode != 2 {
			t.Fatalf("not-a-project exit code = %d, want 2 (stdout: %q; stderr: %q)", result.exitCode, result.stdout, result.stderr)
		}
		if !strings.Contains(result.stderr, "not-a-project:") {
			t.Errorf("stderr = %q, want not-a-project", result.stderr)
		}
		processTestRequireMissing(t, filepath.Join(dir, ".merge-train"))
	})

	t.Run("explicit project", func(t *testing.T) {
		dir := t.TempDir()
		result := processTestRun(t, binary, t.TempDir(), env.env, "--project", dir, "serve")
		if result.exitCode != 2 {
			t.Fatalf("not-a-project exit code = %d, want 2 (stdout: %q; stderr: %q)", result.exitCode, result.stdout, result.stderr)
		}
		if !strings.Contains(result.stderr, "not-a-project:") || !strings.Contains(result.stderr, dir) {
			t.Errorf("stderr = %q, want not-a-project naming %q", result.stderr, dir)
		}
		processTestRequireMissing(t, filepath.Join(dir, ".merge-train"))
	})
}
