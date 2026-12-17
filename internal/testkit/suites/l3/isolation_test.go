package l3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/mcp"
)

type l3ptRuntimeRecord struct {
	PID     int    `json:"pid"`
	Address string `json:"address"`
	MCPURL  string `json:"mcp_url"`
}

func l3ptRequirePath(t *testing.T, path string, wantDir bool) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if info.IsDir() != wantDir {
		t.Fatalf("%s isDir = %v, want %v", path, info.IsDir(), wantDir)
	}
}

func l3ptRequireAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s exists unexpectedly (err=%v)", path, err)
	}
}

func l3ptListFiles(t *testing.T, root string) []string {
	t.Helper()
	var files []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", root, err)
	}
	sort.Strings(files)
	return files
}

func l3ptRequireNoTokenInFiles(t *testing.T, root, token string, skipTop map[string]bool) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		first, _, _ := strings.Cut(filepath.ToSlash(rel), "/")
		if entry.IsDir() {
			if skipTop[first] {
				return filepath.SkipDir
			}
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(data, []byte(token)) {
			t.Errorf("file %s contains the GitHub token", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scanning %s for credentials: %v", root, err)
	}
}

func l3ptNonLoopbackDialTargets(t *testing.T, port string) []string {
	t.Helper()
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatalf("environment failure: enumerating local interfaces: %v", err)
	}
	var targets []string
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addresses, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, address := range addresses {
			var ip net.IP
			switch value := address.(type) {
			case *net.IPNet:
				ip = value.IP
			case *net.IPAddr:
				ip = value.IP
			}
			if ip == nil || ip.IsLoopback() || ip.IsUnspecified() || ip.IsMulticast() {
				continue
			}
			host := ip.String()
			if ip.To16() != nil && ip.To4() == nil && ip.IsLinkLocalUnicast() && iface.Name != "" {
				host += "%" + iface.Name
			}
			targets = append(targets, net.JoinHostPort(host, port))
		}
	}
	sort.Strings(targets)
	unique := make([]string, 0, len(targets))
	for _, target := range targets {
		if len(unique) > 0 && unique[len(unique)-1] == target {
			continue
		}
		unique = append(unique, target)
	}
	if len(unique) == 0 {
		t.Fatal("environment failure: no non-loopback local address is available to verify loopback-only listening")
	}
	return unique
}

func l3ptRuntimeInfo(t *testing.T, projectDir string) l3ptRuntimeRecord {
	t.Helper()
	path := filepath.Join(projectDir, ".merge-train", "runtime.json")
	var record l3ptRuntimeRecord
	l3ptDecodeJSON(t, l3ptReadFile(t, path), &record)
	if record.PID <= 0 {
		t.Fatalf("runtime.json pid = %d, want positive", record.PID)
	}
	return record
}

// TestIsolationDaemonPersistence checks a resident process keeps advancing and landing after caller sessions close.
func TestIsolationDaemonPersistence(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", 100*time.Millisecond),
	)
	projectDir := h.ProjectDir()
	runtimePath := filepath.Join(projectDir, ".merge-train", "runtime.json")
	h.Start()
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID:           9301,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "success",
		CheckSuiteID: 9302,
	})
	h.WaitIdle()

	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	session, err := h.MCP().Connect(ctx, mcp.ConnectOptions{})
	if err != nil {
		cancel()
		t.Fatalf("MCP connect: %v", err)
	}
	statusCall, err := session.Call(ctx, "train.status", map[string]any{"target": "main"})
	if err != nil {
		cancel()
		t.Fatalf("MCP train.status: %v", err)
	}
	if statusCall.IsError {
		cancel()
		t.Fatalf("MCP train.status returned error result: %v", statusCall.Content)
	}
	if err := session.Close(); err != nil {
		cancel()
		t.Fatalf("MCP session close: %v", err)
	}
	cancel()

	worktree := h.Repo().Worktree("isolation-session")
	head := worktree.Commit("train/main/isolation1", map[string]string{"isolation/change.txt": "persist\n"})
	worktree.Push("train/main/isolation1")
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID:           9303,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "success",
		CheckSuiteID: 9304,
	})
	submitted := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      "train/main/isolation1",
		Head:        head,
		Base:        base,
		Tag:         "isolation",
		RequestedBy: "isolation-test",
	})
	if submitted.State != "accepted" {
		t.Fatalf("submit state = %q, want accepted", submitted.State)
	}

	var state string
	h.Eventually(testkit.HangTimeout, func() bool {
		if err := h.ReadOnlyDB().QueryRow("SELECT state FROM segments WHERE id = ?", submitted.SegmentID).Scan(&state); err != nil {
			return false
		}
		return state == "landed"
	})
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head {
		t.Fatalf("remote main head after background landing = %q (exists=%t), want %q", remote, ok, head)
	}
	foundLanded := false
	for _, event := range l3ptStoredEvents(t, h, "main") {
		if event.Type == "segment_landed" && l3ptIntField(t, event.Payload["segment_id"]) == submitted.SegmentID {
			foundLanded = true
		}
	}
	if !foundLanded {
		t.Fatalf("no segment_landed event for segment %d", submitted.SegmentID)
	}

	runtime := l3ptRuntimeInfo(t, projectDir)
	baseURL := h.BaseURL()
	ready := l3ptDo(t, h, http.MethodGet, "/ready", nil)
	if ready.Status != http.StatusOK {
		t.Fatalf("/ready status = %d, want 200; body=%s", ready.Status, ready.Body)
	}
	status := l3ptGetStatus(t, h, "main")
	if status.TargetHead != head {
		t.Fatalf("status target head = %q, want %q", status.TargetHead, head)
	}
	if runtimeAfter := l3ptRuntimeInfo(t, projectDir); runtimeAfter.PID != runtime.PID {
		t.Fatalf("runtime pid changed from %d to %d while serving", runtime.PID, runtimeAfter.PID)
	}

	h.Stop()
	l3ptRequireAbsent(t, runtimePath)
	stoppedCtx, stoppedCancel := context.WithTimeout(context.Background(), time.Second)
	defer stoppedCancel()
	request, err := http.NewRequestWithContext(stoppedCtx, http.MethodGet, baseURL+"/ready", nil)
	if err != nil {
		t.Fatalf("building post-stop request: %v", err)
	}
	if response, err := l3ptHTTPClient.Do(request); err == nil {
		_ = response.Body.Close()
		t.Fatalf("GET /ready after Stop status = %d, want connection failure", response.StatusCode)
	}
}

// TestIsolationSingleInstanceLock checks daemon.lock rejects a second instance without changing files while the first keeps serving.
func TestIsolationSingleInstanceLock(t *testing.T) {
	h := l3ptStart(t,
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
		testkit.WithTimeout(testkit.HangTimeout),
	)
	h.WaitIdle()
	projectDir := h.ProjectDir()
	runtimeDir := filepath.Join(projectDir, ".merge-train")
	runtime := l3ptRuntimeInfo(t, projectDir)
	configPath := filepath.Join(runtimeDir, "config.yaml")

	snapshotPaths := []string{
		filepath.Join(runtimeDir, "runtime.json"),
		filepath.Join(runtimeDir, "daemon.lock"),
		configPath,
		filepath.Join(runtimeDir, ".gitignore"),
		filepath.Join(runtimeDir, "schema.fingerprint"),
	}
	before := make(map[string][]byte, len(snapshotPaths))
	for _, path := range snapshotPaths {
		before[path] = l3ptReadFile(t, path)
	}
	entriesBefore := l3ptDirEntries(t, runtimeDir)

	binary := testkit.BuildBinary(t)
	env, _, _ := l3ptIsolatedCLIEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	defer cancel()
	stdout, stderr, code, err := testkit.RunCLI(ctx, binary, projectDir, env,
		"--project", projectDir,
		"--config", configPath,
		"serve",
	)
	if err != nil {
		t.Fatalf("second serve error = %v (exit code %d)\nstdout:\n%s\nstderr:\n%s", err, code, stdout, stderr)
	}
	if code != 1 {
		t.Fatalf("second serve exit code = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if stdout != "" {
		t.Fatalf("second serve stdout = %q, want empty", stdout)
	}
	if !strings.Contains(stderr, "lock-held") {
		t.Fatalf("second serve stderr = %q, want lock-held", stderr)
	}
	if !strings.Contains(stderr, fmt.Sprintf("pid %d", runtime.PID)) {
		t.Fatalf("second serve stderr = %q, want holder pid %d", stderr, runtime.PID)
	}
	for _, path := range snapshotPaths {
		if after := l3ptReadFile(t, path); !bytes.Equal(after, before[path]) {
			t.Fatalf("second serve changed %s", path)
		}
	}
	entriesAfter := l3ptDirEntries(t, runtimeDir)
	if !l3ptSameStrings(entriesAfter, entriesBefore) {
		t.Fatalf("runtime directory entries changed from %v to %v", entriesBefore, entriesAfter)
	}

	ready := l3ptDo(t, h, http.MethodGet, "/ready", nil)
	if ready.Status != http.StatusOK {
		t.Fatalf("/ready after rejected second instance = %d, want 200; body=%s", ready.Status, ready.Body)
	}
	status := l3ptGetStatus(t, h, "main")
	if status.TargetHead == "" {
		t.Fatal("original process status has no target head")
	}
	l3ptPauseOK(t, h, "main", "lock verification", "operator-1")
	if status = l3ptGetStatus(t, h, "main"); func() bool { paused, _, _ := l3ptPausedInfo(t, status); return !paused }() {
		t.Fatal("original process did not apply pause after rejected second instance")
	}
	if resumed := l3ptResumeOK(t, h, "main", "lock verification done", "operator-1"); resumed.State != "running" {
		t.Fatalf("resume after lock rejection state = %q, want running", resumed.State)
	}
	if runtimeAfter := l3ptRuntimeInfo(t, projectDir); runtimeAfter.PID != runtime.PID {
		t.Fatalf("runtime pid changed from %d to %d after second instance attempt", runtime.PID, runtimeAfter.PID)
	}
	h.Stop()
}

// TestIsolationLoopbackAndRuntimeFiles checks runtime files stay under .merge-train and non-loopback callers cannot connect.
func TestIsolationLoopbackAndRuntimeFiles(t *testing.T) {
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	projectDir := h.ProjectDir()
	rootDir := filepath.Dir(projectDir)
	treeBefore := l3ptOutsideTree(t, projectDir)
	h.Start()

	l3ptGetStatus(t, h, "main")
	l3ptPauseOK(t, h, "main", "layout check", "operator-1")
	l3ptResumeOK(t, h, "main", "layout check done", "operator-1")
	h.WaitIdle()
	l3ptGetConfig(t, h)
	l3ptEvents(t, h, "main")

	treeAfter := l3ptOutsideTree(t, projectDir)
	if strings.Join(treeAfter, "\n") != strings.Join(treeBefore, "\n") {
		t.Fatalf("project files outside .git and .merge-train changed:\nbefore: %v\nafter: %v", treeBefore, treeAfter)
	}
	rootEntries := l3ptDirEntries(t, rootDir)
	wantRoot := []string{"project", "remote.git", "sessions"}
	if !l3ptSameStrings(rootEntries, wantRoot) {
		t.Fatalf("sandbox root entries = %v, want %v", rootEntries, wantRoot)
	}
	l3ptRequireAbsent(t, filepath.Join(projectDir, ".mcp.json"))

	runtimeDir := filepath.Join(projectDir, ".merge-train")
	for _, dir := range []string{"logs", "backups", "tmp", "worktrees"} {
		l3ptRequirePath(t, filepath.Join(runtimeDir, dir), true)
	}
	for _, file := range []string{".gitignore", "config.yaml", "daemon.lock", "runtime.json", "schema.fingerprint", "state.db"} {
		l3ptRequirePath(t, filepath.Join(runtimeDir, file), false)
	}
	for _, path := range []string{
		filepath.Join(projectDir, "daemon.lock"),
		filepath.Join(projectDir, "runtime.json"),
		filepath.Join(projectDir, "state.db"),
		filepath.Join(projectDir, "config.yaml"),
		filepath.Join(rootDir, "daemon.lock"),
		filepath.Join(rootDir, "runtime.json"),
		filepath.Join(rootDir, "state.db"),
	} {
		l3ptRequireAbsent(t, path)
	}

	parsed, err := url.Parse(h.BaseURL())
	if err != nil {
		t.Fatalf("parsing BaseURL %q: %v", h.BaseURL(), err)
	}
	host := parsed.Hostname()
	port := parsed.Port()
	if port == "" {
		t.Fatalf("BaseURL %q has no port", h.BaseURL())
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		t.Fatalf("listener host = %q, want loopback address", host)
	}
	runtime := l3ptRuntimeInfo(t, projectDir)
	if runtime.Address != parsed.Host {
		t.Fatalf("runtime address = %q, want %q", runtime.Address, parsed.Host)
	}
	if !strings.HasPrefix(runtime.MCPURL, "http://"+parsed.Host) {
		t.Fatalf("runtime mcp_url = %q, want host %s", runtime.MCPURL, parsed.Host)
	}

	loopbackConn, err := net.DialTimeout("tcp", net.JoinHostPort(host, port), testkit.HangTimeout)
	if err != nil {
		t.Fatalf("loopback dial %s:%s: %v", host, port, err)
	}
	_ = loopbackConn.Close()
	ready := l3ptDo(t, h, http.MethodGet, "/ready", nil)
	if ready.Status != http.StatusOK {
		t.Fatalf("/ready status = %d, want 200; body=%s", ready.Status, ready.Body)
	}
	nonLoopback := l3ptNonLoopbackDialTargets(t, port)
	for _, target := range nonLoopback {
		conn, err := net.DialTimeout("tcp", target, 500*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			t.Errorf("connected to non-loopback address %s; service must listen on loopback only", target)
		}
	}

	logPath := filepath.Join(runtimeDir, "logs", "daemon.log")
	l3ptRequirePath(t, logPath, false)
	h.Stop()
	if logData := l3ptReadFile(t, logPath); len(logData) == 0 {
		t.Fatal("daemon log is empty after Stop")
	}
}

func l3ptCopyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return os.MkdirAll(target, info.Mode().Perm())
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(link, target)
		}
		source, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = source.Close() }()
		destination, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(destination, source); err != nil {
			_ = destination.Close()
			return err
		}
		return destination.Close()
	})
	if err != nil {
		t.Fatalf("copying %s to %s: %v", src, dst, err)
	}
}

func l3ptStartServeFromCwd(t *testing.T, env *hostLifecycleEnv, cwd, projectDir, configPath string) *hostLifecycleServeProcess {
	t.Helper()
	command := exec.Command(env.binary, "--project", projectDir, "--config", configPath, "serve")
	command.Dir = cwd
	command.Env = env.env()
	stdout := &hostLifecycleBuffer{}
	stderr := &hostLifecycleBuffer{}
	command.Stdout = stdout
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatalf("starting merge-train serve from %s: %v", cwd, err)
	}
	process := &hostLifecycleServeProcess{cmd: command, stdout: stdout, stderr: stderr, done: make(chan struct{})}
	go func() {
		err := command.Wait()
		process.mu.Lock()
		process.waitErr = err
		process.mu.Unlock()
		close(process.done)
	}()
	t.Cleanup(func() { process.kill() })
	return process
}

func l3ptRequireOnlyGlobalFiles(t *testing.T, env *hostLifecycleEnv, allowed map[string]bool) {
	t.Helper()
	for _, root := range []string{env.home, env.xdg, env.tmp} {
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			if !allowed[filepath.Clean(path)] {
				t.Errorf("global directory contains unexpected file %s", path)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("enumerating global directory %s: %v", root, err)
		}
	}
}

// TestIsolationGlobalDirectoriesAndRelocation checks no runtime files land in isolated HOME,
// XDG or TMPDIR, and a relocated project regenerates its slug and managed configuration when
// setup and serve run from another working directory.
func TestIsolationGlobalDirectoriesAndRelocation(t *testing.T) {
	t.Run("isolated home and xdg hold no runtime files after start and stop", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("global-isolation-project")
		port := hostLifecycleFreePort(t)
		setup := env.setup(project, nil, "--port", strconv.Itoa(port), "--mcp=false", "--daemon", "systemd")
		hostLifecycleRequireSuccess(t, "setup", setup)
		stub := newHostLifecycleGitHubStub(t, false)
		configPath := hostLifecycleConfigureServe(t, project, stub.server.URL, "31s", "1h")
		process := l3ptStartServeFromCwd(t, env, project, project, configPath)
		baseURL := hostLifecycleBaseURL(port)
		hostLifecycleWaitReady(t, process, baseURL, testkit.HangTimeout)
		client := hostLifecycleHTTPClient(testkit.HangTimeout)
		defer client.CloseIdleConnections()
		response, err := client.Get(baseURL + "/api/v1/trains/main/status")
		if err != nil {
			t.Fatalf("reading status: %v\n%s", err, process.diagnostics())
		}
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200\n%s", response.StatusCode, process.diagnostics())
		}
		unit := filepath.Join(env.home, ".config", "systemd", "user", hostLifecycleSlug(project)+".service")
		hostLifecycleRequireFile(t, unit)
		allowedGlobal := map[string]bool{filepath.Clean(unit): true}
		l3ptRequireOnlyGlobalFiles(t, env, allowedGlobal)
		process.signal(t, syscall.SIGTERM)
		if code := process.mustWaitExit(t, testkit.HangTimeout); code != 0 {
			t.Fatalf("serve exit code = %d, want 0\n%s", code, process.diagnostics())
		}
		hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))
		l3ptRequireOnlyGlobalFiles(t, env, allowedGlobal)
	})

	t.Run("relocated project gets new slug and managed configuration from another cwd", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		oldProject := env.initProject("relocate-old-project")
		oldPort := hostLifecycleFreePort(t)
		oldSetup := env.setup(oldProject, nil, "--port", strconv.Itoa(oldPort), "--mcp=true", "--daemon", "systemd")
		hostLifecycleRequireSuccess(t, "old project setup", oldSetup)
		oldSlug := hostLifecycleSlug(oldProject)
		oldUnit := filepath.Join(env.home, ".config", "systemd", "user", oldSlug+".service")
		oldUnitContent := l3ptReadFile(t, oldUnit)
		stub := newHostLifecycleGitHubStub(t, false)
		oldConfigPath := hostLifecycleConfigureServe(t, oldProject, stub.server.URL, "31s", "1h")
		oldProcess := env.startServe(oldProject, oldConfigPath)
		hostLifecycleWaitReady(t, oldProcess, hostLifecycleBaseURL(oldPort), testkit.HangTimeout)
		client := hostLifecycleHTTPClient(testkit.HangTimeout)
		response, err := client.Get(hostLifecycleBaseURL(oldPort) + "/api/v1/trains/main/status")
		if err != nil {
			t.Fatalf("old project status: %v\n%s", err, oldProcess.diagnostics())
		}
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		client.CloseIdleConnections()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("old project status = %d, want 200\n%s", response.StatusCode, oldProcess.diagnostics())
		}
		oldProcess.signal(t, syscall.SIGTERM)
		if code := oldProcess.mustWaitExit(t, testkit.HangTimeout); code != 0 {
			t.Fatalf("old serve exit code = %d, want 0\n%s", code, oldProcess.diagnostics())
		}
		oldTree := hostLifecycleTreeSnapshot(t, oldProject)

		newProject := filepath.Join(env.baseDir, "relocate-new-project")
		l3ptCopyTree(t, oldProject, newProject)
		newConfigPath := hostLifecycleConfigPath(newProject)
		if got := hostLifecycleConfigPort(t, newConfigPath); got != oldPort {
			t.Fatalf("copied config port = %d, want old port %d before relocation setup", got, oldPort)
		}
		hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(newProject), "merge-train", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", oldPort))

		cwd := filepath.Join(env.baseDir, "relocation-cwd")
		if err := os.MkdirAll(cwd, 0o755); err != nil {
			t.Fatalf("creating distinct cwd: %v", err)
		}
		newPort := hostLifecycleFreePort(t)
		setup := env.runCLI(cwd, nil, testkit.HangTimeout,
			"--project", newProject,
			"--config", newConfigPath,
			"setup",
			"--port", strconv.Itoa(newPort),
			"--mcp=true",
			"--daemon", "systemd",
		)
		hostLifecycleRequireSuccess(t, "relocated setup", setup)
		newSlug := hostLifecycleSlug(newProject)
		if newSlug == oldSlug {
			t.Fatalf("relocated slug %q equals old slug %q", newSlug, oldSlug)
		}
		newUnit := filepath.Join(env.home, ".config", "systemd", "user", newSlug+".service")
		hostLifecycleRequireMode(t, newUnit, 0o644)
		wantUnit := hostLifecycleExpectedSystemd(newProject, newConfigPath, filepath.Clean(env.binary), hostLifecycleLogsDir(newProject), env.home)
		if got := string(l3ptReadFile(t, newUnit)); got != wantUnit {
			t.Fatalf("relocated systemd unit mismatch:\ngot:\n%s\nwant:\n%s", got, wantUnit)
		}
		if got := l3ptReadFile(t, oldUnit); !bytes.Equal(got, oldUnitContent) {
			t.Fatalf("old managed unit changed during relocation:\nbefore:\n%s\nafter:\n%s", oldUnitContent, got)
		}
		hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(newProject), "merge-train", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", newPort))
		hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(oldProject), "merge-train", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", oldPort))
		if got := hostLifecycleConfigPort(t, newConfigPath); got != newPort {
			t.Fatalf("relocated config port = %d, want %d", got, newPort)
		}
		if got := hostLifecycleConfigPort(t, hostLifecycleConfigPath(oldProject)); got != oldPort {
			t.Fatalf("old config port = %d, want %d", got, oldPort)
		}
		targets := hostLifecycleSQLiteStrings(t, hostLifecycleStateDBPath(newProject), "SELECT target FROM targets ORDER BY target")
		if len(targets) != 1 || targets[0] != "main" {
			t.Fatalf("relocated state targets = %v, want [main]", targets)
		}
		if entries := l3ptDirEntries(t, cwd); len(entries) != 0 {
			t.Fatalf("setup from distinct cwd created entries %v", entries)
		}

		newProcess := l3ptStartServeFromCwd(t, env, cwd, newProject, newConfigPath)
		newBaseURL := hostLifecycleBaseURL(newPort)
		hostLifecycleWaitReady(t, newProcess, newBaseURL, testkit.HangTimeout)
		runtimePath := filepath.Join(newProject, ".merge-train", "runtime.json")
		testkit.Eventually(t, testkit.HangTimeout, func() bool {
			_, err := os.Stat(runtimePath)
			return err == nil
		})
		runtime := l3ptRuntimeInfo(t, newProject)
		if runtime.PID != newProcess.cmd.Process.Pid {
			t.Fatalf("relocated runtime pid = %d, want process pid %d", runtime.PID, newProcess.cmd.Process.Pid)
		}
		if entries := l3ptDirEntries(t, cwd); len(entries) != 0 {
			t.Fatalf("serve from distinct cwd created entries %v", entries)
		}
		serveClient := hostLifecycleHTTPClient(testkit.HangTimeout)
		serveResponse, err := serveClient.Get(newBaseURL + "/api/v1/trains/main/status")
		if err != nil {
			t.Fatalf("relocated status: %v\n%s", err, newProcess.diagnostics())
		}
		serveBody, readErr := io.ReadAll(serveResponse.Body)
		_ = serveResponse.Body.Close()
		serveClient.CloseIdleConnections()
		if readErr != nil || serveResponse.StatusCode != http.StatusOK {
			t.Fatalf("relocated status = %d body=%s err=%v, want 200\n%s", serveResponse.StatusCode, serveBody, readErr, newProcess.diagnostics())
		}
		l3ptRequirePath(t, filepath.Join(newProject, ".merge-train", "logs", "daemon.log"), false)
		allowedGlobal := map[string]bool{
			filepath.Clean(oldUnit): true,
			filepath.Clean(newUnit): true,
		}
		l3ptRequireOnlyGlobalFiles(t, env, allowedGlobal)
		newProcess.signal(t, syscall.SIGTERM)
		if code := newProcess.mustWaitExit(t, testkit.HangTimeout); code != 0 {
			t.Fatalf("relocated serve exit code = %d, want 0\n%s", code, newProcess.diagnostics())
		}
		hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(newProject))
		if after := hostLifecycleTreeSnapshot(t, oldProject); !l3ptSameStrings(after, oldTree) {
			t.Fatalf("old project tree changed after relocation:\nbefore:\n%v\nafter:\n%v", oldTree, after)
		}
		if entries := l3ptDirEntries(t, cwd); len(entries) != 0 {
			t.Fatalf("cwd entries after serve stop = %v, want empty", entries)
		}
		l3ptRequireOnlyGlobalFiles(t, env, allowedGlobal)
	})
}

// TestIsolationNoGitHubCredentials checks the caller, config, logs, state and API errors never expose the GitHub token.
func TestIsolationNoGitHubCredentials(t *testing.T) {
	token := "l3-github-token-6a8f3d2c"
	h := l3ptStart(t, testkit.WithGitHubToken(token))
	projectDir := h.ProjectDir()
	runtimeDir := filepath.Join(projectDir, ".merge-train")
	configPath := filepath.Join(runtimeDir, "config.yaml")

	var responses []l3ptResult
	collect := func(result l3ptResult) l3ptResult {
		responses = append(responses, result)
		return result
	}
	status := collect(l3ptDo(t, h, http.MethodGet, "/api/v1/trains/main/status", nil))
	if status.Status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", status.Status, status.Body)
	}
	configResult := collect(l3ptDo(t, h, http.MethodGet, "/api/v1/trains/config", nil))
	if configResult.Status != http.StatusOK {
		t.Fatalf("config = %d, want 200; body=%s", configResult.Status, configResult.Body)
	}
	events := collect(l3ptDo(t, h, http.MethodGet, "/api/v1/trains/main/events?since=0", nil))
	if events.Status != http.StatusOK {
		t.Fatalf("events = %d, want 200; body=%s", events.Status, events.Body)
	}
	report := collect(l3ptDo(t, h, http.MethodGet, "/api/v1/trains/main/report", nil))
	if report.Status != http.StatusOK {
		t.Fatalf("report = %d, want 200; body=%s", report.Status, report.Body)
	}
	observeTrains := collect(l3ptDo(t, h, http.MethodGet, "/api/v1/observe/trains", nil))
	if observeTrains.Status != http.StatusOK {
		t.Fatalf("observe.trains = %d, want 200; body=%s", observeTrains.Status, observeTrains.Body)
	}
	resumeError := collect(l3ptResumeHTTP(t, h, "main", map[string]any{"requested_by": "isolation-test"}))
	l3ptRequireProblem(t, resumeError, http.StatusConflict, "invalid-state")
	pauseError := collect(l3ptPauseHTTP(t, h, "main", map[string]any{"reason": "missing caller"}))
	l3ptRequireProblem(t, pauseError, http.StatusBadRequest, "invalid-request")
	h.WaitIdle()
	collect(l3ptDo(t, h, http.MethodGet, "/api/v1/trains/main/status", nil))

	for index, response := range responses {
		if bytes.Contains(response.Body, []byte(token)) {
			t.Errorf("API response %d (status %d) body contains the GitHub token: %s", index, response.Status, response.Body)
		}
		for key, values := range response.Header {
			if strings.Contains(key, token) {
				t.Errorf("API response %d header name contains the token", index)
			}
			for _, value := range values {
				if strings.Contains(value, token) {
					t.Errorf("API response %d header %s contains the token", index, key)
				}
			}
		}
	}

	if bytes.Contains(l3ptReadFile(t, configPath), []byte(token)) {
		t.Fatal("project config file contains the GitHub token")
	}
	seenAuthorization := false
	for _, request := range h.GitHub().Requests() {
		if request.Headers.Get("Authorization") == "Bearer "+token {
			seenAuthorization = true
			break
		}
	}
	if !seenAuthorization {
		t.Fatal("service did not send the configured GitHub token to fake GitHub")
	}

	logsDir := filepath.Join(runtimeDir, "logs")
	logFiles := l3ptListFiles(t, logsDir)
	if len(logFiles) == 0 {
		t.Fatal("no log files were created under .merge-train/logs")
	}
	for _, path := range logFiles {
		if bytes.Contains(l3ptReadFile(t, path), []byte(token)) {
			t.Errorf("log file %s contains the GitHub token", path)
		}
	}

	h.Stop()
	l3ptRequireNoTokenInFiles(t, runtimeDir, token, nil)
	l3ptRequireNoTokenInFiles(t, projectDir, token, map[string]bool{".git": true, ".merge-train": true})
	for _, entry := range os.Environ() {
		if strings.Contains(entry, token) {
			t.Fatal("caller process environment contains the GitHub token")
		}
	}
}
