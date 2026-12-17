package l3

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/version"
)

func hostLifecycleSlug(root string) string {
	cleaned := filepath.Clean(root)
	lowered := strings.ToLower(filepath.Base(cleaned))
	var builder strings.Builder
	for _, r := range lowered {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			builder.WriteRune(r)
		} else {
			builder.WriteByte('-')
		}
	}
	name := strings.Trim(builder.String(), "-")
	if name == "" {
		name = "project"
	}
	sum := sha256.Sum256([]byte(cleaned))
	return name + hex.EncodeToString(sum[:])[:8]
}

func hostLifecycleSystemdValue(value string) string {
	return strings.ReplaceAll(value, "%", "%%")
}

func hostLifecycleExecArg(arg string) string {
	escaped := strings.ReplaceAll(arg, "%", "%%")
	escaped = strings.ReplaceAll(escaped, "$", "$$")
	if arg == "" {
		return `""`
	}
	if !strings.ContainsAny(arg, " \t\n\r\"'\\;") {
		return escaped
	}
	escaped = strings.ReplaceAll(escaped, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return `"` + escaped + `"`
}

func hostLifecycleExecStart(args []string) string {
	parts := make([]string, len(args))
	for i, arg := range args {
		parts[i] = hostLifecycleExecArg(arg)
	}
	return strings.Join(parts, " ")
}

func hostLifecycleEnvironmentFile(home string) string {
	return "-" + hostLifecycleSystemdValue(filepath.Join(home, ".config", "merge-train", "github.env"))
}

func hostLifecycleExpectedSystemd(root, configPath, binary, logsDir, home string) string {
	args := []string{binary, "--project", root, "--config", configPath, "serve"}
	return fmt.Sprintf(`[Unit]
Description=merge-train

[Service]
Type=simple
WorkingDirectory=%s
ExecStart=%s
Environment=GOTRACEBACK=crash
EnvironmentFile=%s
Restart=on-failure
RestartSec=5
RestartPreventExitStatus=2
LimitCORE=0
StandardOutput=append:%s
StandardError=append:%s

[Install]
WantedBy=default.target
`,
		hostLifecycleSystemdValue(root),
		hostLifecycleExecStart(args),
		hostLifecycleEnvironmentFile(home),
		hostLifecycleSystemdValue(filepath.Join(logsDir, "daemon.out.log")),
		hostLifecycleSystemdValue(filepath.Join(logsDir, "daemon.err.log")),
	)
}

func hostLifecycleXMLEscape(value string) string {
	return strings.NewReplacer(
		"&", "&amp;",
		"<", "&lt;",
		">", "&gt;",
		`"`, "&quot;",
		"'", "&apos;",
	).Replace(value)
}

func hostLifecycleExpectedLaunchd(label string, args []string, root, outPath, errPath string) string {
	var arguments strings.Builder
	for _, arg := range args {
		arguments.WriteString("\n\t\t<string>")
		arguments.WriteString(hostLifecycleXMLEscape(arg))
		arguments.WriteString("</string>")
	}
	return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>%s</string>
	<key>ProgramArguments</key>
	<array>%s
	</array>
	<key>WorkingDirectory</key>
	<string>%s</string>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<dict>
		<key>SuccessfulExit</key>
		<false/>
	</dict>
	<key>ThrottleInterval</key>
	<integer>10</integer>
	<key>StandardOutPath</key>
	<string>%s</string>
	<key>StandardErrorPath</key>
	<string>%s</string>
</dict>
</plist>
`,
		hostLifecycleXMLEscape(label),
		arguments.String(),
		hostLifecycleXMLEscape(root),
		hostLifecycleXMLEscape(outPath),
		hostLifecycleXMLEscape(errPath),
	)
}

func hostLifecycleQuoteCommandArg(arg string) string {
	if arg == "" {
		return "''"
	}
	if !strings.ContainsAny(arg, " \t\n\r'\"\\$`;&|<>()[]{}*?!#~") {
		return arg
	}
	return "'" + strings.ReplaceAll(arg, "'", `'"'"'`) + "'"
}

// TestHostDaemonManagedConfig checks launchd and systemd managed files, arguments, permissions and printed commands.
func TestHostDaemonManagedConfig(t *testing.T) {
	t.Run("systemd", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("demo-project")
		port := hostLifecycleFreePort(t)
		result := env.setup(project, nil, "--port", strconv.Itoa(port), "--daemon", "systemd", "--mcp=false")
		hostLifecycleRequireSuccess(t, "setup --daemon systemd", result)

		slug := hostLifecycleSlug(project)
		unit := slug + ".service"
		managed := filepath.Join(env.home, ".config", "systemd", "user", unit)
		hostLifecycleRequireMode(t, managed, 0o644)
		want := hostLifecycleExpectedSystemd(project, hostLifecycleConfigPath(project), filepath.Clean(env.binary), hostLifecycleLogsDir(project), env.home)
		got := string(hostLifecycleReadFile(t, managed))
		if got != want {
			t.Errorf("systemd unit mismatch:\ngot:\n%s\nwant:\n%s", got, want)
		}
		wantEnvFile := "EnvironmentFile=" + hostLifecycleEnvironmentFile(env.home) + "\n"
		if !strings.Contains(got, wantEnvFile) {
			t.Errorf("systemd unit missing optional environment file %q:\n%s", wantEnvFile, got)
		}
		if count := strings.Count(got, "EnvironmentFile=-"); count != 1 {
			t.Errorf("optional EnvironmentFile count = %d, want 1:\n%s", count, got)
		}
		for _, forbidden := range []string{"MERGE_TRAIN_GITHUB_TOKEN", "host-lifecycle-token"} {
			if strings.Contains(got, forbidden) {
				t.Errorf("systemd unit contains %q:\n%s", forbidden, got)
			}
		}
		hostLifecycleRequireMissing(t, filepath.Join(env.home, ".config", "merge-train"))
		hostLifecycleRequireMissing(t, filepath.Join(env.home, ".config", "merge-train", "github.env"))
		wantStdout := strings.Join([]string{
			"systemctl --user daemon-reload",
			"systemctl --user enable --now " + unit,
			"systemctl --user disable --now " + unit,
		}, "\n") + "\n"
		if result.stdout != wantStdout {
			t.Errorf("systemd stdout = %q, want %q", result.stdout, wantStdout)
		}
		doc := hostLifecycleParseConfig(t, hostLifecycleConfigPath(project))
		if got := hostLifecycleStringAt(t, doc, "host", "daemon"); got != "systemd" {
			t.Errorf("host.daemon = %q, want systemd", got)
		}
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
	})

	t.Run("systemd environment file escaping", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		home := filepath.Join(env.baseDir, `home %p$q "q" \b`)
		if err := os.MkdirAll(home, 0o755); err != nil {
			t.Fatalf("creating escaped home directory: %v", err)
		}
		env.home = home
		project := env.initProject("demo-project")
		port := hostLifecycleFreePort(t)
		result := env.setup(project, nil, "--port", strconv.Itoa(port), "--daemon", "systemd", "--mcp=false")
		hostLifecycleRequireSuccess(t, "setup --daemon systemd with escaped home", result)

		slug := hostLifecycleSlug(project)
		managed := filepath.Join(env.home, ".config", "systemd", "user", slug+".service")
		hostLifecycleRequireMode(t, managed, 0o644)
		want := hostLifecycleExpectedSystemd(project, hostLifecycleConfigPath(project), filepath.Clean(env.binary), hostLifecycleLogsDir(project), env.home)
		got := string(hostLifecycleReadFile(t, managed))
		if got != want {
			t.Errorf("escaped-home systemd unit mismatch:\ngot:\n%s\nwant:\n%s", got, want)
		}
		wantPath := env.baseDir + `/home %%p$q "q" \b/.config/merge-train/github.env`
		wantEnvFile := "EnvironmentFile=-" + wantPath + "\n"
		if !strings.Contains(got, wantEnvFile) {
			t.Errorf("escaped-home systemd unit missing %q:\n%s", wantEnvFile, got)
		}
		for _, forbidden := range []string{"MERGE_TRAIN_GITHUB_TOKEN", "host-lifecycle-token"} {
			if strings.Contains(got, forbidden) {
				t.Errorf("escaped-home systemd unit contains %q:\n%s", forbidden, got)
			}
		}
		hostLifecycleRequireMissing(t, filepath.Join(env.home, ".config", "merge-train"))
		hostLifecycleRequireMissing(t, filepath.Join(env.home, ".config", "merge-train", "github.env"))
	})

	t.Run("launchd", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("demo-project")
		port := hostLifecycleFreePort(t)
		globalPath := filepath.Join(env.baseDir, "global.yaml")
		hostLifecycleWriteFile(t, globalPath, []byte("host:\n  daemon-label-prefix: \"dev.example\"\n"))
		result := env.setup(project, []string{"MERGE_TRAIN_GLOBAL_CONFIG=" + globalPath}, "--port", strconv.Itoa(port), "--daemon", "launchd", "--mcp=false")
		hostLifecycleRequireSuccess(t, "setup --daemon launchd", result)

		slug := hostLifecycleSlug(project)
		label := "dev.example." + slug
		managed := filepath.Join(env.home, "Library", "LaunchAgents", label+".plist")
		hostLifecycleRequireMode(t, managed, 0o644)
		args := []string{
			filepath.Clean(env.binary),
			"--project", project,
			"--config", hostLifecycleConfigPath(project),
			"serve",
		}
		want := hostLifecycleExpectedLaunchd(label, args, project,
			filepath.Join(hostLifecycleLogsDir(project), "daemon.out.log"),
			filepath.Join(hostLifecycleLogsDir(project), "daemon.err.log"),
		)
		if got := string(hostLifecycleReadFile(t, managed)); got != want {
			t.Errorf("launchd plist mismatch:\ngot:\n%s\nwant:\n%s", got, want)
		}
		load := fmt.Sprintf("launchctl bootstrap gui/%d %s", os.Getuid(), hostLifecycleQuoteCommandArg(managed))
		unload := fmt.Sprintf("launchctl bootout gui/%d %s", os.Getuid(), hostLifecycleQuoteCommandArg(managed))
		wantStdout := load + "\n" + unload + "\n"
		if result.stdout != wantStdout {
			t.Errorf("launchd stdout = %q, want %q", result.stdout, wantStdout)
		}
		doc := hostLifecycleParseConfig(t, hostLifecycleConfigPath(project))
		if got := hostLifecycleStringAt(t, doc, "host", "daemon"); got != "launchd" {
			t.Errorf("host.daemon = %q, want launchd", got)
		}
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
	})
}

// TestHostDaemonLockHeld checks a held daemon lock rejects setup, migrate and serve without rewriting files.
func TestHostDaemonLockHeld(t *testing.T) {
	env := newHostLifecycleEnv(t)
	project := env.initProject("lock-held-project")
	port := hostLifecycleFreePort(t)
	setup := env.setup(project, nil, "--port", strconv.Itoa(port), "--mcp=true", "--daemon", "none")
	hostLifecycleRequireSuccess(t, "setup", setup)

	configPath := hostLifecycleConfigPath(project)
	lockPath := hostLifecycleLockPath(project)
	holder := struct {
		PID       int    `json:"pid"`
		Project   string `json:"project"`
		StartedAt string `json:"started_at"`
		Version   string `json:"version"`
		Address   string `json:"address"`
		Config    string `json:"config"`
	}{
		PID:       os.Getpid(),
		Project:   project,
		StartedAt: "2026-12-14T10:00:00Z",
		Version:   version.Version,
		Address:   "127.0.0.1:41731",
		Config:    configPath,
	}
	data, err := json.MarshalIndent(holder, "", "  ")
	if err != nil {
		t.Fatalf("encoding lock holder: %v", err)
	}
	data = append(data, '\n')
	file, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatalf("opening lock file: %v", err)
	}
	if err := file.Truncate(0); err != nil {
		_ = file.Close()
		t.Fatalf("truncating lock file: %v", err)
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		t.Fatalf("writing lock holder: %v", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		t.Fatalf("acquiring test lock: %v", err)
	}
	defer func() {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		_ = file.Close()
	}()

	hostLifecycleFreezeTree(t, project)
	before := hostLifecycleTreeSnapshot(t, project)
	commands := []struct {
		name string
		run  func() hostLifecycleCLIResult
	}{
		{
			name: "setup",
			run: func() hostLifecycleCLIResult {
				return env.setup(project, nil, "--force", "--port", strconv.Itoa(port), "--mcp=true")
			},
		},
		{
			name: "migrate",
			run: func() hostLifecycleCLIResult {
				return env.runProjectCommand(project, configPath, nil, testkit.HangTimeout, "migrate")
			},
		},
		{
			name: "serve",
			run: func() hostLifecycleCLIResult {
				return env.runProjectCommand(project, configPath, nil, testkit.HangTimeout, "serve")
			},
		},
	}
	for _, command := range commands {
		t.Run(command.name, func(t *testing.T) {
			result := command.run()
			hostLifecycleRequireFailure(t, command.name+" with lock held", result, 1,
				"lock-held",
				fmt.Sprintf("pid %d", os.Getpid()),
				"started_at 2026-12-14T10:00:00Z",
				"address 127.0.0.1:41731",
			)
			if after := hostLifecycleTreeSnapshot(t, project); !reflectStringsEqual(after, before) {
				t.Errorf("project tree changed while lock held:\nbefore: %v\nafter: %v", before, after)
			}
			hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))
		})
	}
}

func reflectStringsEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

type hostLifecycleGitHubStub struct {
	server       *httptest.Server
	head         string
	block        bool
	entered      chan struct{}
	release      chan struct{}
	enteredOnce  sync.Once
	releaseOnce  sync.Once
	mu           sync.Mutex
	requestPaths []string
}

func newHostLifecycleGitHubStub(t *testing.T, block bool) *hostLifecycleGitHubStub {
	t.Helper()
	stub := &hostLifecycleGitHubStub{
		head:    "0123456789abcdef0123456789abcdef01234567",
		block:   block,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	stub.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stub.mu.Lock()
		stub.requestPaths = append(stub.requestPaths, r.Method+" "+r.URL.Path)
		stub.mu.Unlock()
		if strings.HasSuffix(r.URL.Path, "/git/ref/heads/main") {
			if stub.block {
				stub.enteredOnce.Do(func() { close(stub.entered) })
				select {
				case <-stub.release:
				case <-r.Context().Done():
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"object": map[string]any{"sha": stub.head}})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]any{"message": "Not Found"})
	}))
	t.Cleanup(func() {
		stub.unblock()
		stub.server.Close()
	})
	return stub
}

func (s *hostLifecycleGitHubStub) unblock() {
	s.releaseOnce.Do(func() { close(s.release) })
}

func (s *hostLifecycleGitHubStub) port() int {
	address, ok := s.server.Listener.Addr().(*net.TCPAddr)
	if !ok {
		return 0
	}
	return address.Port
}

func (s *hostLifecycleGitHubStub) requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requestPaths...)
}

func hostLifecycleConfigureServe(t *testing.T, project string, githubBaseURL, drainTimeout, pollInterval string) string {
	t.Helper()
	configPath := hostLifecycleConfigPath(project)
	text := string(hostLifecycleReadFile(t, configPath))
	if githubBaseURL != "" {
		text = hostLifecycleReplace(t, text, "base-url: https://api.github.com", "base-url: "+githubBaseURL)
	}
	if pollInterval != "" {
		text = hostLifecycleReplace(t, text, "poll-interval: 20s", "poll-interval: "+pollInterval)
	}
	if drainTimeout != "" {
		text = hostLifecycleReplace(t, text, "drain-timeout: 40s", "drain-timeout: "+drainTimeout)
	}
	if err := os.WriteFile(configPath, []byte(text), 0o644); err != nil {
		t.Fatalf("writing serve configuration %s: %v", configPath, err)
	}
	return configPath
}

type hostLifecycleHTTPResult struct {
	status int
	body   []byte
	err    error
}

const hostLifecycleWatchHandshakeTimeout = testkit.HangTimeout

type hostLifecycleWatchConns struct {
	mu    sync.Mutex
	conns []net.Conn
}

func (c *hostLifecycleWatchConns) dial(ctx context.Context, network, address string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: hostLifecycleWatchHandshakeTimeout}
	conn, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(time.Now().Add(hostLifecycleWatchHandshakeTimeout)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	c.mu.Lock()
	c.conns = append(c.conns, conn)
	c.mu.Unlock()
	return conn, nil
}

func (c *hostLifecycleWatchConns) setDeadlines(readDeadline, writeDeadline time.Time) error {
	c.mu.Lock()
	conns := append([]net.Conn(nil), c.conns...)
	c.mu.Unlock()
	var errs []error
	for _, conn := range conns {
		if err := conn.SetReadDeadline(readDeadline); err != nil {
			errs = append(errs, err)
		}
		if err := conn.SetWriteDeadline(writeDeadline); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

type hostLifecycleWatchStream struct {
	response    *http.Response
	conns       *hostLifecycleWatchConns
	ready       chan bool
	done        chan struct{}
	mu          sync.Mutex
	readErr     error
	deadlineErr error
}

func hostLifecycleOpenWatch(t *testing.T, baseURL, target string) *hostLifecycleWatchStream {
	t.Helper()
	conns := &hostLifecycleWatchConns{}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           conns.dial,
		ResponseHeaderTimeout: hostLifecycleWatchHandshakeTimeout,
		TLSHandshakeTimeout:   hostLifecycleWatchHandshakeTimeout,
	}
	client := &http.Client{Transport: transport}
	request, err := http.NewRequest(http.MethodGet, baseURL+"/api/v1/trains/"+target+"/watch", nil)
	if err != nil {
		transport.CloseIdleConnections()
		t.Fatalf("building watch request: %v", err)
	}
	response, err := client.Do(request)
	if err != nil {
		transport.CloseIdleConnections()
		t.Fatalf("opening watch stream: %v", err)
	}
	if err := conns.setDeadlines(time.Now().Add(hostLifecycleWatchHandshakeTimeout), time.Time{}); err != nil {
		_ = response.Body.Close()
		transport.CloseIdleConnections()
		t.Fatalf("setting watch ready deadline: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		transport.CloseIdleConnections()
		t.Fatalf("watch status = %d body=%s, want 200", response.StatusCode, body)
	}
	t.Cleanup(func() {
		_ = response.Body.Close()
		transport.CloseIdleConnections()
	})
	stream := &hostLifecycleWatchStream{
		response: response,
		conns:    conns,
		ready:    make(chan bool, 1),
		done:     make(chan struct{}),
	}
	go func() {
		defer close(stream.done)
		defer func() { _ = response.Body.Close() }()
		reader := bufio.NewReader(response.Body)
		ready := false
		for {
			line, readErr := reader.ReadString('\n')
			if !ready && strings.Contains(line, `"type":"ready"`) {
				ready = true
				if err := stream.conns.setDeadlines(time.Time{}, time.Time{}); err != nil {
					stream.mu.Lock()
					stream.deadlineErr = err
					stream.mu.Unlock()
				}
				stream.ready <- true
			}
			if readErr != nil {
				if !errors.Is(readErr, io.EOF) {
					stream.mu.Lock()
					stream.readErr = readErr
					stream.mu.Unlock()
				}
				if !ready {
					stream.ready <- false
				}
				return
			}
		}
	}()
	return stream
}

func (s *hostLifecycleWatchStream) waitReady(t *testing.T, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case ready := <-s.ready:
		if !ready {
			s.mu.Lock()
			readErr := s.readErr
			s.mu.Unlock()
			if readErr != nil {
				t.Fatalf("watch stream ended before the ready frame: %v", readErr)
			}
			t.Fatalf("watch stream ended before the ready frame")
		}
		s.mu.Lock()
		deadlineErr := s.deadlineErr
		s.mu.Unlock()
		if deadlineErr != nil {
			t.Fatalf("clearing watch ready deadline: %v", deadlineErr)
		}
	case <-timer.C:
		t.Fatalf("watch stream did not send the ready frame within %s", timeout)
	}
}

func (s *hostLifecycleWatchStream) waitDone(t *testing.T, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-s.done:
	case <-timer.C:
		t.Fatalf("watch stream did not close within %s", timeout)
	}
}

func hostLifecycleStartEventsPoll(t *testing.T, baseURL, target string, waitSeconds int) (<-chan hostLifecycleHTTPResult, context.CancelFunc) {
	t.Helper()
	timeout := time.Duration(waitSeconds)*time.Second + testkit.HangTimeout
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	results := make(chan hostLifecycleHTTPResult, 1)
	go func() {
		client := &http.Client{Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}, Timeout: timeout}
		address := fmt.Sprintf("%s/api/v1/trains/%s/events?wait=%d", baseURL, target, waitSeconds)
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
		if err != nil {
			results <- hostLifecycleHTTPResult{err: err}
			return
		}
		response, err := client.Do(request)
		if err != nil {
			results <- hostLifecycleHTTPResult{err: err}
			return
		}
		body, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		client.CloseIdleConnections()
		results <- hostLifecycleHTTPResult{status: response.StatusCode, body: body, err: readErr}
	}()
	return results, cancel
}

func hostLifecycleSocketFDCount(pid int) (int, error) {
	entries, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
	if err != nil {
		return 0, err
	}
	count := 0
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join(fmt.Sprintf("/proc/%d/fd", pid), entry.Name()))
		if err == nil && strings.HasPrefix(target, "socket:[") {
			count++
		}
	}
	return count, nil
}

func hostLifecycleWaitSocketAccepted(t *testing.T, process *hostLifecycleServeProcess, baseline int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if code, exited := process.exitResult(); exited {
			t.Fatalf("merge-train serve exited while waiting for the long-poll connection: code %d\n%s", code, process.diagnostics())
		}
		count, err := hostLifecycleSocketFDCount(process.cmd.Process.Pid)
		if err != nil {
			t.Fatalf("counting merge-train serve sockets: %v", err)
		}
		if count > baseline {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("long-poll connection was not accepted within %s\n%s", timeout, process.diagnostics())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func hostLifecycleBaseURL(port int) string {
	return fmt.Sprintf("http://127.0.0.1:%d", port)
}

// TestHostDaemonGracefulShutdown checks ordered shutdown finishes within drain-timeout with active watcher and long-poll.
func TestHostDaemonGracefulShutdown(t *testing.T) {
	env := newHostLifecycleEnv(t)
	project := env.initProject("graceful-shutdown")
	stub := newHostLifecycleGitHubStub(t, false)
	port := hostLifecycleFreePortAvoiding(t, stub.port())
	setup := env.setup(project, nil, "--port", strconv.Itoa(port), "--mcp=false", "--daemon", "none")
	hostLifecycleRequireSuccess(t, "setup", setup)
	configPath := hostLifecycleConfigureServe(t, project, stub.server.URL, "31s", "1h")
	configState := hostLifecycleFreezeState(t, configPath)
	baseURL := hostLifecycleBaseURL(port)

	process := env.startServe(project, configPath)
	hostLifecycleWaitReady(t, process, baseURL, testkit.HangTimeout)

	client := hostLifecycleHTTPClient(testkit.HangTimeout)
	defer client.CloseIdleConnections()
	response, err := client.Get(baseURL + "/api/v1/trains/main/status")
	if err != nil {
		t.Fatalf("registering target status: %v\n%s", err, process.diagnostics())
	}
	body, readErr := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if readErr != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("status response = %d %s (err %v), want 200\n%s", response.StatusCode, body, readErr, process.diagnostics())
	}
	if len(stub.requests()) == 0 {
		t.Fatal("target status did not consult the GitHub stub")
	}

	watch := hostLifecycleOpenWatch(t, baseURL, "main")
	watch.waitReady(t, testkit.HangTimeout)

	baseline, err := hostLifecycleSocketFDCount(process.cmd.Process.Pid)
	if err != nil {
		t.Fatalf("counting baseline sockets: %v", err)
	}
	eventsResults, cancelEvents := hostLifecycleStartEventsPoll(t, baseURL, "main", 2)
	defer cancelEvents()
	hostLifecycleWaitSocketAccepted(t, process, baseline, testkit.HangTimeout)

	started := time.Now()
	process.signal(t, syscall.SIGTERM)

	var pollResult hostLifecycleHTTPResult
	select {
	case pollResult = <-eventsResults:
	case <-time.After(testkit.HangTimeout):
		t.Fatalf("long-poll did not finish during drain\n%s", process.diagnostics())
	}
	if pollResult.err != nil {
		t.Fatalf("long-poll during shutdown failed: %v\n%s", pollResult.err, process.diagnostics())
	}
	if pollResult.status != http.StatusOK {
		t.Fatalf("long-poll status = %d body=%s, want 200", pollResult.status, pollResult.body)
	}
	watch.waitDone(t, testkit.HangTimeout)

	const drainTimeout = 31 * time.Second
	code := process.mustWaitExit(t, drainTimeout+5*time.Second)
	elapsed := time.Since(started)
	if code != 0 {
		t.Fatalf("serve exit code = %d, want 0\n%s", code, process.diagnostics())
	}
	if elapsed >= drainTimeout {
		t.Errorf("shutdown took %s, want less than drain-timeout %s", elapsed, drainTimeout)
	}
	hostLifecycleRequireUnchanged(t, configPath, configState)
	hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))

	lockFile, err := os.OpenFile(hostLifecycleLockPath(project), os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("opening daemon.lock after shutdown: %v", err)
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lockFile.Close()
		t.Fatalf("daemon lock still held after shutdown: %v", err)
	}
	_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
	_ = lockFile.Close()
	hostLifecycleRequireFile(t, filepath.Join(hostLifecycleLogsDir(project), "daemon.log"))
}

// secondSignalExitWait stays well below the 31-second drain timeout so a late
// exit fails the test instead of waiting for the drain to finish.
const secondSignalExitWait = 25 * time.Second

// TestHostDaemonSecondSignal checks a second stop signal exits with code 130 while drain is in progress.
func TestHostDaemonSecondSignal(t *testing.T) {
	env := newHostLifecycleEnv(t)
	project := env.initProject("second-signal")
	stub := newHostLifecycleGitHubStub(t, true)
	port := hostLifecycleFreePortAvoiding(t, stub.port())
	setup := env.setup(project, nil, "--port", strconv.Itoa(port), "--mcp=false", "--daemon", "none")
	hostLifecycleRequireSuccess(t, "setup", setup)
	configPath := hostLifecycleConfigureServe(t, project, stub.server.URL, "31s", "1h")
	configState := hostLifecycleFreezeState(t, configPath)
	baseURL := hostLifecycleBaseURL(port)

	process := env.startServe(project, configPath)
	hostLifecycleWaitReady(t, process, baseURL, testkit.HangTimeout)

	statusCtx, cancelStatus := context.WithCancel(context.Background())
	defer cancelStatus()
	statusResults := make(chan hostLifecycleHTTPResult, 1)
	go func() {
		client := hostLifecycleHTTPClient(testkit.HangTimeout)
		request, err := http.NewRequestWithContext(statusCtx, http.MethodGet, baseURL+"/api/v1/trains/main/status", nil)
		if err != nil {
			statusResults <- hostLifecycleHTTPResult{err: err}
			return
		}
		response, err := client.Do(request)
		if err != nil {
			statusResults <- hostLifecycleHTTPResult{err: err}
			client.CloseIdleConnections()
			return
		}
		body, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		client.CloseIdleConnections()
		statusResults <- hostLifecycleHTTPResult{status: response.StatusCode, body: body, err: readErr}
	}()

	select {
	case <-stub.entered:
	case <-time.After(testkit.HangTimeout):
		t.Fatalf("status did not reach the blocking GitHub stub\n%s", process.diagnostics())
	}

	process.signal(t, syscall.SIGTERM)
	address := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(testkit.HangTimeout)
	for {
		if code, exited := process.exitResult(); exited {
			t.Fatalf("serve exited before the second signal with code %d\n%s", code, process.diagnostics())
		}
		connection, dialErr := net.DialTimeout("tcp", address, 100*time.Millisecond)
		if dialErr != nil {
			break
		}
		_ = connection.Close()
		if time.Now().After(deadline) {
			t.Fatalf("listen address %s still accepted connections after SIGTERM\n%s", address, process.diagnostics())
		}
		time.Sleep(10 * time.Millisecond)
	}

	process.signal(t, syscall.SIGTERM)
	code := process.mustWaitExit(t, secondSignalExitWait)
	if code != 130 {
		t.Fatalf("serve exit code after second signal = %d, want 130\n%s", code, process.diagnostics())
	}
	for _, fragment := range []string{"interrupted", "second stop signal"} {
		if !strings.Contains(process.stderr.String(), fragment) {
			t.Errorf("serve stderr = %q, want fragment %q", process.stderr.String(), fragment)
		}
	}
	hostLifecycleRequireUnchanged(t, configPath, configState)
	stub.unblock()
	cancelStatus()
	select {
	case <-statusResults:
	case <-time.After(testkit.HangTimeout):
		t.Fatal("status request did not return after serve exited")
	}
}
