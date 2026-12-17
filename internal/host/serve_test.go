package host

import (
	"bufio"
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
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	speeddb "github.com/vislake/speed/pkg/db"

	"github.com/wangzw/merge-train/internal/problem"
	"github.com/wangzw/merge-train/internal/testkit/portalloc"
	"github.com/wangzw/merge-train/internal/version"
)

const serveTestHelperEnv = "HOST_SERVE_TEST_HELPER"

func TestMain(m *testing.M) {
	if os.Getenv(serveTestHelperEnv) == "1" {
		os.Exit(serveTestHelperMain())
	}
	os.Exit(m.Run())
}

func serveTestHelperMain() int {
	if os.Getenv("HOST_SERVE_TEST_ENV_PROBE") == "1" {
		record, err := json.Marshal(map[string]string{
			"HOME":                      os.Getenv("HOME"),
			"XDG_CONFIG_HOME":           os.Getenv("XDG_CONFIG_HOME"),
			"MERGE_TRAIN_GLOBAL_CONFIG": os.Getenv("MERGE_TRAIN_GLOBAL_CONFIG"),
			"MERGE_TRAIN_CONFIG":        os.Getenv("MERGE_TRAIN_CONFIG"),
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "serve helper encode environment: %v\n", err)
			return 1
		}
		fmt.Fprintln(os.Stderr, string(record))
		return 0
	}
	if os.Getenv("HOST_SERVE_TEST_STDERR_GATE") == "1" {
		fmt.Fprintln(os.Stderr, "stderr-gate-ready")
		reader := bufio.NewReader(os.Stdin)
		payload := []byte(strings.Repeat("x", 2048) + "\n")
		for {
			if _, err := reader.ReadByte(); err != nil {
				return 0
			}
			for i := 0; i < 8; i++ {
				if _, err := os.Stderr.Write(payload); err != nil {
					return 1
				}
			}
			if _, err := os.Stderr.Write([]byte("stderr-gate-done\n")); err != nil {
				return 1
			}
		}
	}
	root := os.Getenv("HOST_SERVE_TEST_ROOT")
	configPath := os.Getenv("HOST_SERVE_TEST_CONFIG")
	if root == "" || configPath == "" {
		fmt.Fprintln(os.Stderr, "serve helper: root and config are required")
		return 2
	}
	paths := newRuntimePaths(root, configPath)
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(signals)
	ctx := signalContext(context.Background(), signals, os.Exit)
	err := runServe(ctx, paths)
	if err != nil {
		return reportError(os.Stderr, err)
	}
	return 0
}

type serveTestProject struct {
	root     string
	paths    runtimePaths
	port     int
	reserved []*serveTestReservedPort
}

type serveTestReservedPort struct {
	reservation *portalloc.Reservation
	port        int
	once        sync.Once
}

func (p *serveTestReservedPort) release() {
	p.once.Do(func() {
		_ = p.reservation.Release()
	})
}

func serveTestReservePort(t *testing.T) *serveTestReservedPort {
	t.Helper()
	return serveTestTrackReservedPort(t, portalloc.ReserveForTest(t))
}

func serveTestReservePortOn(t *testing.T, port int) *serveTestReservedPort {
	t.Helper()
	return serveTestTrackReservedPort(t, portalloc.ReserveOnForTest(t, port))
}

func serveTestReserveIPv6Port(t *testing.T) *serveTestReservedPort {
	t.Helper()
	return serveTestTrackReservedPort(t, portalloc.ReserveIPv6ForTest(t))
}

func serveTestTrackReservedPort(t *testing.T, reservation *portalloc.Reservation) *serveTestReservedPort {
	t.Helper()
	reserved := &serveTestReservedPort{reservation: reservation, port: reservation.Port()}
	t.Cleanup(reserved.release)
	return reserved
}

func (p serveTestProject) releaseReservedPorts() {
	for _, reserved := range p.reserved {
		reserved.release()
	}
}

func serveTestProjectConfig(t *testing.T, root string, port int, githubURL string) (runtimePaths, []byte) {
	t.Helper()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	body := string(renderProjectConfig(port, 5, "none", "merge-train"))
	body = strings.Replace(body, "base-url: https://api.github.com", "base-url: "+githubURL, 1)
	return paths, []byte(body)
}

func serveTestNewProject(t *testing.T, mutate func(string) string) serveTestProject {
	t.Helper()
	reserved := serveTestReservePort(t)
	return serveTestNewProjectForPort(t, reserved.port, mutate, reserved)
}

func serveTestNewProjectForPort(t *testing.T, port int, mutate func(string) string, reserved ...*serveTestReservedPort) serveTestProject {
	t.Helper()
	githubServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(githubServer.Close)

	root := t.TempDir()
	paths, body := serveTestProjectConfig(t, root, port, githubServer.URL)
	if mutate != nil {
		body = []byte(mutate(string(body)))
	}
	if err := os.MkdirAll(paths.Dir, 0o755); err != nil {
		t.Fatalf("creating runtime directory: %v", err)
	}
	if err := os.WriteFile(paths.Config, body, 0o600); err != nil {
		t.Fatalf("writing project configuration: %v", err)
	}
	return serveTestProject{root: root, paths: paths, port: port, reserved: reserved}
}

type serveTestChild struct {
	cmd     *exec.Cmd
	done    chan struct{}
	mu      sync.Mutex
	waitErr error
	stderr  *processTestSyncBuffer
}

func serveTestStartChild(t *testing.T, project serveTestProject, extraEnv ...map[string]string) *serveTestChild {
	t.Helper()
	overrides := map[string]string{
		serveTestHelperEnv:         "1",
		"HOST_SERVE_TEST_ROOT":     project.root,
		"HOST_SERVE_TEST_CONFIG":   project.paths.Config,
		"MERGE_TRAIN_GITHUB_TOKEN": "test-token",
	}
	for _, extra := range extraEnv {
		for key, value := range extra {
			overrides[key] = value
		}
	}
	return serveTestStartChildEnv(t, project, hostTestIsolatedEnv(t, overrides))
}

func serveTestStartChildEnv(t *testing.T, project serveTestProject, env []string) *serveTestChild {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Dir = project.root
	cmd.Env = env
	child := &serveTestChild{cmd: cmd, done: make(chan struct{}), stderr: &processTestSyncBuffer{}}
	cmd.Stdout = io.Discard
	cmd.Stderr = child.stderr
	project.releaseReservedPorts()
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting serve helper process: %v", err)
	}
	go func() {
		err := cmd.Wait()
		child.mu.Lock()
		child.waitErr = err
		child.mu.Unlock()
		close(child.done)
	}()
	t.Cleanup(func() { child.terminate() })
	return child
}

func serveTestHelperEnvWithoutGitHubToken(t *testing.T, project serveTestProject) []string {
	t.Helper()
	values := map[string]string{
		serveTestHelperEnv:       "1",
		"HOST_SERVE_TEST_ROOT":   project.root,
		"HOST_SERVE_TEST_CONFIG": project.paths.Config,
	}
	env := hostTestIsolatedEnv(t, values)
	filtered := make([]string, 0, len(env))
	for _, entry := range env {
		if strings.HasPrefix(entry, "MERGE_TRAIN_GITHUB_TOKEN=") {
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered
}

func (c *serveTestChild) terminate() {
	select {
	case <-c.done:
		return
	default:
	}
	_ = c.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-c.done:
	case <-time.After(3 * time.Second):
		_ = c.cmd.Process.Kill()
		<-c.done
	}
}

func (c *serveTestChild) result() (error, bool) {
	select {
	case <-c.done:
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.waitErr, true
	default:
		return nil, false
	}
}

func (c *serveTestChild) wait(t *testing.T, timeout time.Duration) error {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-c.done:
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.waitErr
	case <-timer.C:
		t.Fatalf("timed out after %s waiting for the serve process to exit (%s)", timeout, strings.TrimSpace(c.stderr.String()))
		return nil
	}
}

func (c *serveTestChild) exitCode() int {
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

func (c *serveTestChild) output() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stderr.String()
}

func serveTestWaitStatus(t *testing.T, proc *serveTestChild, url string, want int) (int, []byte) {
	t.Helper()
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		if err, exited := proc.result(); exited {
			t.Fatalf("serve exited before %s answered: %v (%s)", url, err, strings.TrimSpace(proc.output()))
		}
		resp, err := client.Get(url)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			switch {
			case readErr != nil:
				lastErr = readErr
			case resp.StatusCode == want:
				return resp.StatusCode, body
			default:
				lastErr = fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			}
		} else {
			lastErr = err
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to return %d: %v (%s)", url, want, lastErr, strings.TrimSpace(proc.output()))
	return 0, nil
}

func serveTestRequest(t *testing.T, method, url string) (int, []byte) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatalf("building %s %s: %v", method, url, err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, url, err)
	}
	return resp.StatusCode, body
}

func serveTestWaitRuntime(t *testing.T, proc *serveTestChild, path string) []byte {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if err, exited := proc.result(); exited {
			t.Fatalf("serve exited before runtime record appeared: %v (%s)", err, strings.TrimSpace(proc.output()))
		}
		data, err := os.ReadFile(path)
		if err == nil && json.Valid(data) {
			return data
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for runtime record %s", path)
	return nil
}

func serveTestDecodeRuntime(t *testing.T, data []byte) runtimeRecord {
	t.Helper()
	var record runtimeRecord
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("decoding runtime record: %v", err)
	}
	return record
}

func serveTestPathPresent(paths map[string]json.RawMessage, path string) bool {
	_, ok := paths[path]
	return ok
}

func serveTestAcquireLockAfterServe(t *testing.T, project serveTestProject) {
	t.Helper()
	handle, err := acquireLock(project.paths, lockHolder{
		PID:       os.Getpid(),
		Project:   project.root,
		StartedAt: time.Now().UTC().Format(time.RFC3339),
		Version:   version.Version,
	})
	if err != nil {
		t.Fatalf("acquiring lock after serve exited: %v", err)
	}
	if err := handle.release(); err != nil {
		t.Fatalf("releasing lock after serve exited: %v", err)
	}
}

// TestServeHealthReadinessOpenAPIAndShutdown checks real serve startup, probe and document endpoints, runtime record and lock lifetime, and signal shutdown cleanup.
func TestServeHealthReadinessOpenAPIAndShutdown(t *testing.T) {
	project := serveTestNewProject(t, nil)
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", project.port)

	expectedRegistry, expectedSnapshot, err := loadValidatedConfig(context.Background(), project.paths, true)
	if err != nil {
		t.Fatalf("loadValidatedConfig before serve: %v", err)
	}
	wantAddress := fmt.Sprintf("127.0.0.1:%d", project.port)
	if expectedSnapshot.ListenAddress != wantAddress {
		t.Fatalf("ListenAddress = %q, want %q", expectedSnapshot.ListenAddress, wantAddress)
	}
	expectedFingerprint, err := computeFingerprint(expectedRegistry)
	if err != nil {
		t.Fatalf("computeFingerprint: %v", err)
	}

	child := serveTestStartChild(t, project)
	_, healthBody := serveTestWaitStatus(t, child, baseURL+"/health", http.StatusOK)
	if !strings.Contains(string(healthBody), `"ok"`) {
		t.Errorf("/health body = %s, want status ok", healthBody)
	}
	rawRuntime := serveTestWaitRuntime(t, child, project.paths.Runtime)
	record := serveTestDecodeRuntime(t, rawRuntime)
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
	startedAt, parseErr := time.Parse(time.RFC3339, record.StartedAt)
	if parseErr != nil {
		t.Errorf("runtime started_at %q: %v", record.StartedAt, parseErr)
	} else if !strings.HasSuffix(record.StartedAt, "Z") || startedAt.Location() != time.UTC {
		t.Errorf("runtime started_at %q is not UTC RFC3339", record.StartedAt)
	}

	fingerprint, exists, err := readFingerprint(project.paths.Fingerprint)
	if err != nil {
		t.Fatalf("reading schema fingerprint: %v", err)
	}
	if !exists || fingerprint != expectedFingerprint {
		t.Errorf("schema fingerprint = (%q, %v), want (%q, true)", fingerprint, exists, expectedFingerprint)
	}

	if _, statErr := os.Stat(project.paths.Runtime); statErr != nil {
		t.Fatalf("runtime record missing before /ready: %v", statErr)
	}
	status, readyBody := serveTestRequest(t, http.MethodGet, baseURL+"/ready")
	if status != http.StatusOK {
		t.Fatalf("/ready status = %d, want 200: %s", status, readyBody)
	}
	if !strings.Contains(string(readyBody), `"ready"`) {
		t.Errorf("/ready body = %s, want status ready", readyBody)
	}
	if _, statErr := os.Stat(project.paths.Runtime); statErr != nil {
		t.Fatalf("runtime record missing during /ready: %v", statErr)
	}

	lockData, err := os.ReadFile(project.paths.Lock)
	if err != nil {
		t.Fatalf("reading lock file: %v", err)
	}
	var holder lockHolder
	if err := json.Unmarshal(lockData, &holder); err != nil {
		t.Fatalf("decoding lock holder: %v", err)
	}
	if holder.PID != child.cmd.Process.Pid || holder.Project != project.root || holder.Address != wantAddress || holder.Config != project.paths.Config || holder.Version != version.Version {
		t.Errorf("lock holder = %+v", holder)
	}
	if _, parseErr := time.Parse(time.RFC3339, holder.StartedAt); parseErr != nil {
		t.Errorf("lock started_at %q: %v", holder.StartedAt, parseErr)
	}
	if _, lockErr := acquireLock(project.paths, lockHolder{PID: 4242, Project: project.root, StartedAt: holder.StartedAt, Version: version.Version}); lockErr == nil {
		t.Fatal("acquired daemon lock while serve was running")
	} else if identifier, code := classifyError(lockErr); identifier != "lock-held" || code != 1 {
		t.Fatalf("contending lock error = (%q, %d): %v", identifier, code, lockErr)
	}

	status, document := serveTestRequest(t, http.MethodGet, baseURL+"/openapi.json")
	if status != http.StatusOK {
		t.Fatalf("/openapi.json status = %d, want 200: %s", status, document)
	}
	var doc struct {
		OpenAPI    string                     `json:"openapi"`
		Paths      map[string]json.RawMessage `json:"paths"`
		Components struct {
			Schemas map[string]json.RawMessage `json:"schemas"`
		} `json:"components"`
		Fragments []struct {
			Module string `json:"module"`
		} `json:"x-fragments"`
	}
	if err := json.Unmarshal(document, &doc); err != nil {
		t.Fatalf("decoding /openapi.json: %v", err)
	}
	if doc.OpenAPI == "" {
		t.Error("/openapi.json has no openapi version")
	}
	for _, path := range []string{"/api/v1/trains/{target}/status", "/api/v1/observe/trains"} {
		if !serveTestPathPresent(doc.Paths, path) {
			t.Errorf("/openapi.json missing path %q", path)
		}
	}
	if len(doc.Components.Schemas["Problem"]) == 0 {
		t.Error("/openapi.json missing shared Problem schema")
	}
	var fragmentModules []string
	for _, fragment := range doc.Fragments {
		fragmentModules = append(fragmentModules, fragment.Module)
	}
	for _, module := range []string{"train", "observe"} {
		if !slices.Contains(fragmentModules, module) {
			t.Errorf("/openapi.json fragments = %v, want %q included", fragmentModules, module)
		}
	}

	if err := child.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM to serve process: %v", err)
	}
	if err := child.wait(t, 15*time.Second); err != nil {
		t.Fatalf("serve process exited with error after SIGTERM: %v (%s)", err, strings.TrimSpace(child.output()))
	}
	if code := child.exitCode(); code != 0 {
		t.Fatalf("serve process exit code = %d, want 0", code)
	}
	if _, err := os.Stat(project.paths.Runtime); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("runtime record still exists after shutdown: %v", err)
	}
	serveTestAcquireLockAfterServe(t, project)
	logData, logErr := os.ReadFile(filepath.Join(project.paths.Logs, "daemon.log"))
	if logErr != nil && !errors.Is(logErr, os.ErrNotExist) {
		t.Fatalf("reading daemon log: %v", logErr)
	}
	if strings.Contains(string(logData), "export backend") {
		t.Errorf("unconfigured observability produced a warning: %s", logData)
	}
}

// TestServePortInUse checks a taken listen address fails as port-in-use without a runtime record and releases the lock.
func TestServePortInUse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupying a port: %v", err)
	}
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port

	githubServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	}))
	defer githubServer.Close()

	root := t.TempDir()
	paths, body := serveTestProjectConfig(t, root, port, githubServer.URL)
	if err := os.MkdirAll(paths.Dir, 0o755); err != nil {
		t.Fatalf("creating runtime directory: %v", err)
	}
	if err := os.WriteFile(paths.Config, body, 0o600); err != nil {
		t.Fatalf("writing project configuration: %v", err)
	}
	project := serveTestProject{root: root, paths: paths, port: port}

	child := serveTestStartChild(t, project)
	waitErr := child.wait(t, 15*time.Second)
	if waitErr == nil {
		t.Fatal("serve process succeeded with an occupied port")
	}
	if code := child.exitCode(); code != 1 {
		t.Fatalf("occupied port exit code = %d, want 1: %v (%s)", code, waitErr, strings.TrimSpace(child.output()))
	}
	output := child.output()
	if !strings.Contains(output, "port-in-use:") {
		t.Fatalf("occupied port output = %q, want port-in-use", output)
	}
	if _, statErr := os.Stat(paths.Runtime); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("runtime record exists after port-in-use: %v", statErr)
	}
	serveTestAcquireLockAfterServe(t, project)
	after, readErr := os.ReadFile(paths.Config)
	if readErr != nil {
		t.Fatalf("reading configuration after port-in-use: %v", readErr)
	}
	if string(after) != string(body) {
		t.Error("configuration changed after port-in-use")
	}
}

// TestServeInvalidConfig checks invalid project configurations fail as config-error before serving, without a runtime record, and release the lock.
func TestServeInvalidConfig(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*testing.T, string) string
		wantKey string
	}{
		{
			name: "host validation failure",
			mutate: func(t *testing.T, body string) string {
				return hostTestReplaceOnce(t, body, "drain-timeout: 40s", "drain-timeout: 30s")
			},
			wantKey: "http.listeners.loopback.drain-timeout",
		},
		{
			name:   "malformed yaml",
			mutate: func(*testing.T, string) string { return "host: [\n" },
		},
		{
			name: "listener unknown key",
			mutate: func(t *testing.T, body string) string {
				return hostTestReplaceOnce(t, body, "      write-timeout: 0s\n", "      write-timeout: 0s\n      write-timout: 0s\n")
			},
			wantKey: "http.listeners.loopback.write-timout",
		},
		{
			name: "endpoint unknown key",
			mutate: func(t *testing.T, body string) string {
				return hostTestReplaceOnce(t, body, "      max-body-bytes: 1048576\n", "      max-body-bytes: 1048576\n      max-body-byte: 1\n")
			},
			wantKey: "http.endpoints.api.max-body-byte",
		},
		{
			name: "ops endpoint lacks probe prefixes",
			mutate: func(t *testing.T, body string) string {
				return hostTestReplaceOnce(t, body, "  endpoint: ops\n", "  endpoint: api\n")
			},
			wantKey: "http.endpoints.api.prefixes",
		},
		{
			name: "duplicate endpoint prefix",
			mutate: func(t *testing.T, body string) string {
				return hostTestAddEndpoint(t, body, "dup", "/api")
			},
			wantKey: "http.endpoints.dup.prefixes",
		},
		{
			name: "shadowing endpoint prefix",
			mutate: func(t *testing.T, body string) string {
				return hostTestAddEndpoint(t, body, "shadow", "/mcp/train")
			},
			wantKey: "http.endpoints.shadow.prefixes",
		},
		{
			name: "empty endpoint prefix",
			mutate: func(t *testing.T, body string) string {
				return hostTestReplaceOnce(t, body, "prefixes: [\"/api\", \"/mcp\"]", "prefixes: [\"/api\", \"\"]")
			},
			wantKey: "http.endpoints.api.prefixes",
		},
		{
			name: "unitless zero write-timeout",
			mutate: func(t *testing.T, body string) string {
				return hostTestReplaceOnce(t, body, "      write-timeout: 0s\n", "      write-timeout: \"0\"\n")
			},
			wantKey: "http.listeners.loopback.write-timeout",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			project := serveTestNewProject(t, func(body string) string { return tc.mutate(t, body) })
			child := serveTestStartChild(t, project)
			waitErr := child.wait(t, 15*time.Second)
			if waitErr == nil {
				t.Fatal("serve process succeeded with invalid configuration")
			}
			if code := child.exitCode(); code != 2 {
				t.Fatalf("invalid configuration exit code = %d, want 2: %v (%s)", code, waitErr, strings.TrimSpace(child.output()))
			}
			output := child.output()
			if !strings.Contains(output, "config-error:") {
				t.Fatalf("invalid configuration output = %q, want config-error", output)
			}
			if tc.wantKey != "" && !strings.Contains(output, tc.wantKey) {
				t.Errorf("invalid configuration output = %q, want key %q", output, tc.wantKey)
			}
			if _, statErr := os.Stat(project.paths.Runtime); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("runtime record exists after config failure: %v", statErr)
			}
			serveTestAcquireLockAfterServe(t, project)
		})
	}
}

// TestServeMetricsDisabled checks serve starts with the noop metrics injection, serves probes, and omits the observe metrics route.
func TestServeMetricsDisabled(t *testing.T) {
	project := serveTestNewProject(t, func(body string) string {
		return strings.Replace(body, "  metrics: true\n", "  metrics: false\n", 1)
	})
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", project.port)

	child := serveTestStartChild(t, project)
	_, _ = serveTestWaitStatus(t, child, baseURL+"/health", http.StatusOK)
	serveTestWaitRuntime(t, child, project.paths.Runtime)
	status, body := serveTestRequest(t, http.MethodGet, baseURL+"/ready")
	if status != http.StatusOK {
		t.Fatalf("/ready status = %d, want 200: %s", status, body)
	}
	status, body = serveTestRequest(t, http.MethodGet, baseURL+"/api/v1/observe/metrics")
	if status != http.StatusNotFound {
		t.Errorf("/api/v1/observe/metrics status = %d, want 404 when observe.metrics is false: %s", status, body)
	}
	if err := child.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM to serve process: %v", err)
	}
	if err := child.wait(t, 15*time.Second); err != nil {
		t.Fatalf("serve process with observe.metrics=false exited with error: %v (%s)", err, strings.TrimSpace(child.output()))
	}
	if code := child.exitCode(); code != 0 {
		t.Fatalf("serve process exit code = %d, want 0", code)
	}
	if _, err := os.Stat(project.paths.Runtime); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("runtime record still exists after shutdown: %v", err)
	}
	serveTestAcquireLockAfterServe(t, project)
}

// TestServeErrorMapping checks startup error classification and original message retention.
func TestServeErrorMapping(t *testing.T) {
	if mapped := mapServeDriveError(nil, ""); mapped != nil {
		t.Fatalf("mapServeDriveError(nil) = %v, want nil", mapped)
	}
	portErr := mapServeDriveError(fmt.Errorf("core: module %q Serve: %w", "http", fmt.Errorf("listener bind: %w", syscall.EADDRINUSE)), "")
	if identifier, code := classifyError(portErr); identifier != "port-in-use" || code != 1 {
		t.Fatalf("address-in-use mapping = (%q, %d): %v", identifier, code, portErr)
	}
	if !strings.HasPrefix(portErr.Error(), "port-in-use: ") {
		t.Fatalf("address-in-use text = %q", portErr.Error())
	}

	backupPath := filepath.Join(t.TempDir(), "backups", "state-20261215T000000Z.db")
	migrationErr := mapServeDriveError(fmt.Errorf("core: module %q Migrate: migration 0001_init.sql: %w", "db.sqlite", speeddb.ErrMigrationFailed), backupPath)
	if identifier, code := classifyError(migrationErr); identifier != "migration-failed" || code != 1 {
		t.Fatalf("migration failure mapping = (%q, %d): %v", identifier, code, migrationErr)
	}
	if !strings.Contains(migrationErr.Error(), backupPath) {
		t.Fatalf("migration failure text %q lacks backup path %q", migrationErr.Error(), backupPath)
	}

	configErr := mapServeDriveError(fmt.Errorf("core: module %q Prepare: %w", "train", &problem.ConfigError{
		Key:    "train.default-target",
		Value:  "",
		Detail: "is required",
	}), "")
	if identifier, code := classifyError(configErr); identifier != "config-error" || code != 2 {
		t.Fatalf("config failure mapping = (%q, %d): %v", identifier, code, configErr)
	}

	stopText := `core: module "http" Stop: http: drain timeout`
	stopErr := mapServeDriveError(errors.New(stopText), "")
	if identifier, code := classifyError(stopErr); identifier != "startup-failed" || code != 1 {
		t.Fatalf("stop failure mapping = (%q, %d): %v", identifier, code, stopErr)
	}
	if stopErr.Error() != stopText {
		t.Fatalf("stop failure text = %q, want %q", stopErr.Error(), stopText)
	}
}

// TestServeCustomMCPPathIPv6 checks serve runtime.json records the non-default MCP path on an IPv6 loopback address.
func TestServeCustomMCPPathIPv6(t *testing.T) {
	reserved := serveTestReserveIPv6Port(t)
	port := reserved.port
	project := serveTestNewProjectForPort(t, port, func(body string) string {
		body = hostTestReplaceOnce(t, body, fmt.Sprintf("address: 127.0.0.1:%d", port), fmt.Sprintf("address: \"[::1]:%d\"", port))
		return hostTestReplaceOnce(t, body, "/mcp/train", "/mcp/stream")
	}, reserved)
	baseURL := fmt.Sprintf("http://[::1]:%d", port)

	child := serveTestStartChild(t, project)
	_, _ = serveTestWaitStatus(t, child, baseURL+"/health", http.StatusOK)
	record := serveTestDecodeRuntime(t, serveTestWaitRuntime(t, child, project.paths.Runtime))
	if want := fmt.Sprintf("[::1]:%d", port); record.Address != want {
		t.Errorf("runtime address = %q, want %q", record.Address, want)
	}
	if want := fmt.Sprintf("http://[::1]:%d/mcp/stream", port); record.MCPURL != want {
		t.Errorf("runtime mcp_url = %q, want %q", record.MCPURL, want)
	}
	if err := child.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM to serve process: %v", err)
	}
	if err := child.wait(t, 15*time.Second); err != nil {
		t.Fatalf("serve process exited with error after SIGTERM: %v (%s)", err, strings.TrimSpace(child.output()))
	}
	if code := child.exitCode(); code != 0 {
		t.Fatalf("serve process exit code = %d, want 0", code)
	}
	serveTestAcquireLockAfterServe(t, project)
}

// TestServeExtraListenerMCPURL checks serve runtime.json records the MCP URL from the listener carrying the MCP endpoint.
func TestServeExtraListenerMCPURL(t *testing.T) {
	loopbackPort := serveTestReservePort(t)
	extraPort := serveTestReservePort(t)
	for extraPort.port == loopbackPort.port {
		extraPort.release()
		extraPort = serveTestReservePort(t)
	}
	project := serveTestNewProjectForPort(t, loopbackPort.port, func(body string) string {
		body = hostTestReplaceOnce(t, body, "  endpoints:\n", fmt.Sprintf("    extra:\n      address: 127.0.0.1:%d\n      drain-timeout: 40s\n      write-timeout: 0s\n  endpoints:\n", extraPort.port))
		return hostTestReplaceOnce(t, body, "    api:\n      listener: loopback\n", "    api:\n      listener: extra\n")
	}, loopbackPort, extraPort)
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", loopbackPort.port)

	child := serveTestStartChild(t, project)
	_, _ = serveTestWaitStatus(t, child, baseURL+"/health", http.StatusOK)
	record := serveTestDecodeRuntime(t, serveTestWaitRuntime(t, child, project.paths.Runtime))
	if want := fmt.Sprintf("http://127.0.0.1:%d/mcp/train", extraPort.port); record.MCPURL != want {
		t.Errorf("runtime mcp_url = %q, want %q", record.MCPURL, want)
	}
	if err := child.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM to serve process: %v", err)
	}
	if err := child.wait(t, 15*time.Second); err != nil {
		t.Fatalf("serve process exited with error after SIGTERM: %v (%s)", err, strings.TrimSpace(child.output()))
	}
	if code := child.exitCode(); code != 0 {
		t.Fatalf("serve process exit code = %d, want 0", code)
	}
	serveTestAcquireLockAfterServe(t, project)
}

// TestServeHelperProcessIsolatesEnvironment checks serve helper subprocesses ignore inherited user configuration paths.
func TestServeHelperProcessIsolatesEnvironment(t *testing.T) {
	fakeEnv := hostTestPoisonEnvironment(t)
	root := t.TempDir()
	project := serveTestProject{root: root, paths: newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))}
	child := serveTestStartChild(t, project, map[string]string{"HOST_SERVE_TEST_ENV_PROBE": "1"})
	if err := child.wait(t, 10*time.Second); err != nil {
		t.Fatalf("serve env probe exited with error: %v (%s)", err, strings.TrimSpace(child.output()))
	}
	var childEnv map[string]string
	if err := json.Unmarshal([]byte(strings.TrimSpace(child.output())), &childEnv); err != nil {
		t.Fatalf("decoding serve helper environment %q: %v", child.output(), err)
	}
	for key, fakeValue := range fakeEnv {
		if got := childEnv[key]; got == fakeValue {
			t.Errorf("serve helper %s = %q, want isolated value", key, got)
		} else if key != "MERGE_TRAIN_CONFIG" && got == "" {
			t.Errorf("serve helper %s is empty, want isolated value", key)
		}
	}
}

// TestServeChildOutputDuringStderrWrites checks child stderr reads remain synchronized while the helper writes controlled output.
func TestServeChildOutputDuringStderrWrites(t *testing.T) {
	child, stdin := serveTestStartStderrGateChild(t)
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(child.output(), "stderr-gate-ready") {
		if time.Now().After(deadline) {
			t.Fatalf("serve gate helper did not become ready (%s)", strings.TrimSpace(child.output()))
		}
		runtime.Gosched()
	}

	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = child.output()
			runtime.Gosched()
		}
	}()
	for round := 1; round <= 4; round++ {
		if _, err := stdin.Write([]byte{'x'}); err != nil {
			t.Fatalf("triggering stderr write round %d: %v", round, err)
		}
		for strings.Count(child.output(), "stderr-gate-done\n") < round {
			if time.Now().After(deadline) {
				t.Fatalf("serve gate helper did not finish round %d", round)
			}
			runtime.Gosched()
		}
	}
	close(stop)
	<-readerDone
	if err := stdin.Close(); err != nil {
		t.Fatalf("closing gate helper stdin: %v", err)
	}
	if err := child.wait(t, 10*time.Second); err != nil {
		t.Fatalf("gate helper exited with error: %v", err)
	}
}

func serveTestStartStderrGateChild(t *testing.T) (*serveTestChild, io.WriteCloser) {
	t.Helper()
	root := t.TempDir()
	cmd := exec.Command(os.Args[0])
	cmd.Dir = root
	cmd.Env = hostTestIsolatedEnv(t, map[string]string{
		serveTestHelperEnv:            "1",
		"HOST_SERVE_TEST_STDERR_GATE": "1",
	})
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("creating gate helper stdin pipe: %v", err)
	}
	child := &serveTestChild{cmd: cmd, done: make(chan struct{}), stderr: &processTestSyncBuffer{}}
	cmd.Stdout = io.Discard
	cmd.Stderr = child.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting serve gate helper process: %v", err)
	}
	go func() {
		err := cmd.Wait()
		child.mu.Lock()
		child.waitErr = err
		child.mu.Unlock()
		close(child.done)
	}()
	t.Cleanup(func() {
		_ = stdin.Close()
		child.terminate()
	})
	return child, stdin
}

// TestServeMissingGitHubToken checks serve fails with config-error and exit code 2 before opening the configured port when no GitHub token is available.
func TestServeMissingGitHubToken(t *testing.T) {
	wantLine := "config-error: MERGE_TRAIN_GITHUB_TOKEN (empty): "
	cases := []struct {
		name  string
		env   bool
		token string
	}{
		{name: "unset"},
		{name: "empty", env: true},
		{name: "whitespace", env: true, token: " \t  "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reserved := serveTestReservePort(t)
			project := serveTestNewProjectForPort(t, reserved.port, nil)
			env := serveTestHelperEnvWithoutGitHubToken(t, project)
			if tc.env {
				env = append(env, "MERGE_TRAIN_GITHUB_TOKEN="+tc.token)
			}
			child := serveTestStartChildEnv(t, project, env)
			waitErr := child.wait(t, 15*time.Second)
			if waitErr == nil {
				t.Fatal("serve process succeeded without a GitHub token")
			}
			output := child.output()
			if code := child.exitCode(); code != 2 {
				t.Fatalf("missing token exit code = %d, want 2: %v (%s)", code, waitErr, strings.TrimSpace(output))
			}
			if strings.Contains(output, "startup-failed") {
				t.Errorf("missing token output = %q, want no startup-failed", output)
			}
			if strings.Contains(output, "port-in-use") {
				t.Errorf("missing token output = %q, want no port-in-use", output)
			}
			lines := strings.Split(strings.TrimSpace(output), "\n")
			errorLine := lines[len(lines)-1]
			if !strings.HasPrefix(errorLine, wantLine) {
				t.Errorf("missing token error line = %q, want prefix %q", errorLine, wantLine)
			}
			if strings.Contains(errorLine, `core: module "train" New:`) {
				t.Errorf("missing token error line = %q, want no module wrapper", errorLine)
			}
			if tc.token != "" && strings.Contains(output, tc.token) {
				t.Errorf("missing token output = %q, want no echo of token %q", output, tc.token)
			}
			if _, statErr := os.Stat(project.paths.Runtime); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("runtime record exists after missing token failure: %v", statErr)
			}
			serveTestAcquireLockAfterServe(t, project)
		})
	}
}

// TestSetupAndMigrateSucceedWithoutGitHubToken checks setup and migrate do not require MERGE_TRAIN_GITHUB_TOKEN.
func TestSetupAndMigrateSucceedWithoutGitHubToken(t *testing.T) {
	for _, tc := range []struct {
		name  string
		token string
	}{
		{name: "empty", token: ""},
		{name: "whitespace", token: " \t "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("MERGE_TRAIN_GITHUB_TOKEN", tc.token)
			root := t.TempDir()
			paths := setupTestPaths(root)
			setupResult := setupTestRunSetup(t, root, setupOptions{MCP: false}, setupTestMissingGlobal(t), setupTestInfo(t))
			if setupResult.Error != "" {
				t.Fatalf("setup without GitHub token error = %s (identifier %q, exit %d)", setupResult.Error, setupResult.Identifier, setupResult.ExitCode)
			}
			migrateResult := migrateTestRun(t, root, paths)
			if migrateResult.Error != "" {
				t.Fatalf("migrate without GitHub token error = %s (identifier %q, exit %d)", migrateResult.Error, migrateResult.Identifier, migrateResult.ExitCode)
			}
			setupTestRequireFile(t, paths.Config)
			setupTestRequireTrainTables(t, paths.Database)
			migrateTestRequireFingerprint(t, paths.Fingerprint)
		})
	}
}
