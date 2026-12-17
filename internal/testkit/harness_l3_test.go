package testkit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func l3TestRequest(t *testing.T, method, target string, body []byte) (int, []byte) {
	t.Helper()
	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{Proxy: nil},
	}
	defer client.CloseIdleConnections()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequest(method, target, reader)
	if err != nil {
		t.Fatalf("building %s %s: %v", method, target, err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, target, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, target, err)
	}
	return response.StatusCode, data
}

func l3TestProjectTree(t *testing.T, root string) []string {
	t.Helper()
	var entries []string
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		first, _, _ := strings.Cut(rel, "/")
		if entry.IsDir() && (first == ".git" || first == ".merge-train") {
			return filepath.SkipDir
		}
		entries = append(entries, rel)
		return nil
	})
	if err != nil {
		t.Fatalf("walking project tree %s: %v", root, err)
	}
	sort.Strings(entries)
	return entries
}

func l3RequirePath(t *testing.T, path string, wantDir bool) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if info.IsDir() != wantDir {
		t.Fatalf("%s isDir = %v, want %v", path, info.IsDir(), wantDir)
	}
}

// TestHarnessL3StartLayoutAndConfig checks L3 startup readiness, sandbox layout, config overrides and graceful stop.
func TestHarnessL3StartLayoutAndConfig(t *testing.T) {
	h := NewHarness(t,
		WithTier(TierL3),
		WithRepoFixture("linear"),
		WithGitHubToken("l3-env-token"),
		WithTimeout(20*time.Second),
		WithConfigOverride("train.poll-interval", 250*time.Millisecond),
	)
	projectDir := h.ProjectDir()
	rootDir := filepath.Dir(projectDir)
	beforeTree := l3TestProjectTree(t, projectDir)
	h.Start()

	status, body := l3TestRequest(t, http.MethodGet, h.BaseURL()+"/ready", nil)
	if status != http.StatusOK {
		t.Fatalf("/ready status = %d body=%s, want 200", status, body)
	}
	status, body = l3TestRequest(t, http.MethodGet, h.BaseURL()+"/health", nil)
	if status != http.StatusOK || !strings.Contains(string(body), `"ok"`) {
		t.Fatalf("/health = %d %s, want 200 ok", status, body)
	}
	if h.Clock() != nil {
		t.Fatalf("Clock() = %v, want nil for L3", h.Clock())
	}

	for _, dir := range []string{
		filepath.Join(rootDir, "remote.git"),
		projectDir,
		filepath.Join(rootDir, "sessions"),
	} {
		l3RequirePath(t, dir, true)
	}
	rootEntries, err := os.ReadDir(rootDir)
	if err != nil {
		t.Fatalf("reading sandbox root: %v", err)
	}
	var rootNames []string
	for _, entry := range rootEntries {
		rootNames = append(rootNames, entry.Name())
	}
	sort.Strings(rootNames)
	if want := []string{"project", "remote.git", "sessions"}; len(rootNames) != len(want) || strings.Join(rootNames, ",") != strings.Join(want, ",") {
		t.Fatalf("sandbox root entries = %v, want %v", rootNames, want)
	}

	afterTree := l3TestProjectTree(t, projectDir)
	if strings.Join(beforeTree, "\n") != strings.Join(afterTree, "\n") {
		t.Fatalf("project files outside .merge-train changed:\nbefore: %v\nafter: %v", beforeTree, afterTree)
	}
	if _, err := os.Stat(filepath.Join(projectDir, ".mcp.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf(".mcp.json exists with --mcp=false (err=%v)", err)
	}

	runtimeDir := filepath.Join(projectDir, ".merge-train")
	for _, dir := range []string{"logs", "backups", "tmp", "worktrees"} {
		l3RequirePath(t, filepath.Join(runtimeDir, dir), true)
	}
	for _, file := range []string{".gitignore", "config.yaml", "daemon.lock", "runtime.json", "schema.fingerprint", "state.db"} {
		l3RequirePath(t, filepath.Join(runtimeDir, file), false)
	}
	gitignore, err := os.ReadFile(filepath.Join(runtimeDir, ".gitignore"))
	if err != nil {
		t.Fatalf("reading .gitignore: %v", err)
	}
	if string(gitignore) != "*\n!.gitignore\n" {
		t.Fatalf(".gitignore = %q, want %q", gitignore, "*\n!.gitignore\n")
	}
	process := getL3Process(h)
	if process == nil {
		t.Fatal("L3 process state is missing after Start")
	}
	runtimePID, err := readL3RuntimePID(projectDir)
	if err != nil {
		t.Fatalf("reading runtime.json: %v", err)
	}
	if runtimePID != process.pid() {
		t.Fatalf("runtime pid = %d, want process pid %d", runtimePID, process.pid())
	}
	l3RequirePath(t, filepath.Join(runtimeDir, "logs", "daemon.log"), false)

	document, err := readL3ConfigDocument(filepath.Join(runtimeDir, "config.yaml"))
	if err != nil {
		t.Fatalf("reading L3 config: %v", err)
	}
	baseURL, err := configStringValue(document, "github.base-url", "")
	if err != nil || baseURL != h.GitHub().URL() {
		t.Fatalf("github.base-url = %q (err %v), want fake GitHub %q", baseURL, err, h.GitHub().URL())
	}
	if owner, _ := configStringValue(document, "github.owner", ""); owner != "example" {
		t.Fatalf("github.owner = %q, want example", owner)
	}
	if repoName, _ := configStringValue(document, "github.repo", ""); repoName != "project" {
		t.Fatalf("github.repo = %q, want project", repoName)
	}
	dsn, err := configStringValue(document, "db.sqlite.dsn", "")
	if err != nil || !strings.Contains(dsn, ".merge-train/state.db") {
		t.Fatalf("db.sqlite.dsn = %q (err %v), want runtime state.db", dsn, err)
	}
	logOutputs, ok := lookupConfigPath(document, "log.outputs")
	if !ok {
		t.Fatal("config is missing log.outputs")
	}
	outputs, ok := logOutputs.([]any)
	if !ok || len(outputs) == 0 {
		t.Fatalf("log.outputs = %#v, want file outputs", logOutputs)
	}
	firstOutput, ok := outputs[0].(map[string]any)
	if !ok || firstOutput["path"] != ".merge-train/logs/daemon.log" {
		t.Fatalf("first log output = %#v, want path .merge-train/logs/daemon.log", outputs[0])
	}
	address, err := configStringValue(document, "http.listeners.loopback.address", "")
	if err != nil || "http://"+address != h.BaseURL() {
		t.Fatalf("listen address = %q (err %v), want BaseURL %q", address, err, h.BaseURL())
	}
	if poll, err := configDurationValue(document, "train.poll-interval", 0); err != nil || poll != 250*time.Millisecond {
		t.Fatalf("train.poll-interval = %s (err %v), want 250ms", poll, err)
	}
	if failure, err := configDurationValue(document, "train.failure-timeout", 0); err != nil || failure != 60*time.Second {
		t.Fatalf("train.failure-timeout = %s (err %v), want 60s", failure, err)
	}
	if drain, err := configDurationValue(document, "http.listeners.loopback.drain-timeout", 0); err != nil || drain != 40*time.Second {
		t.Fatalf("drain-timeout = %s (err %v), want 40s", drain, err)
	}
	if daemon, _ := configStringValue(document, "host.daemon", ""); daemon != "none" {
		t.Fatalf("host.daemon = %q, want none", daemon)
	}

	h.WaitIdle()
	var targetCount int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM targets WHERE target = ?", "main").Scan(&targetCount); err != nil {
		t.Fatalf("querying targets: %v", err)
	}
	if targetCount != 1 {
		t.Fatalf("target main count = %d, want 1", targetCount)
	}
	requests := h.GitHub().Requests()
	tokenSeen := false
	for _, request := range requests {
		if request.Headers.Get("Authorization") == "Bearer l3-env-token" {
			tokenSeen = true
			break
		}
	}
	if !tokenSeen {
		t.Fatalf("no fake GitHub request carried session token in %d requests", len(requests))
	}

	messages := h.stopMessages()
	if len(messages) > 0 {
		t.Fatalf("Stop reported issues:\n%s", strings.Join(messages, "\n"))
	}
	if code := process.exitCode(); code != 0 {
		t.Fatalf("serve exit code = %d, want 0\n%s", code, l3FailureDetails(h, process))
	}
	if _, err := os.Stat(l3RuntimeRecordPath(projectDir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("runtime.json after Stop: %v", err)
	}
	logData, err := os.ReadFile(process.logPath)
	if err != nil {
		t.Fatalf("reading daemon log %s: %v", process.logPath, err)
	}
	if len(logData) == 0 {
		t.Fatal("daemon log is empty after Stop")
	}
}

// TestHarnessL3WaitIdle checks synchronous train.sync and read-only action observation converge idle.
func TestHarnessL3WaitIdle(t *testing.T) {
	h := NewHarness(t,
		WithTier(TierL3),
		WithRepoFixture("linear"),
		WithTimeout(20*time.Second),
		WithConfigOverride("train.poll-interval", 5*time.Second),
	)
	h.Start()
	h.GitHub().SetProtection("main", RequiredCheck{Context: "unit", AppID: 1})
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	worktree := h.Repo().Worktree("l3-wait-session")
	head := worktree.Commit("train/main/l3-wait", map[string]string{"src/app.txt": "wait-idle\n"})
	worktree.Push("train/main/l3-wait")
	payload, err := json.Marshal(map[string]any{
		"target":       "main",
		"branch":       "train/main/l3-wait",
		"head":         head,
		"base":         base,
		"tag":          "l3-wait",
		"requested_by": "l3-test",
	})
	if err != nil {
		t.Fatalf("encoding submit request: %v", err)
	}
	status, body := l3TestRequest(t, http.MethodPost, h.BaseURL()+"/api/v1/trains/submit", payload)
	if status < 200 || status >= 300 {
		t.Fatalf("submit status = %d body=%s, want 2xx", status, body)
	}
	var submitted struct {
		SegmentID int64 `json:"segment_id"`
	}
	if err := json.Unmarshal(body, &submitted); err != nil || submitted.SegmentID == 0 {
		t.Fatalf("decoding submit response: err=%v body=%s", err, body)
	}
	h.WaitIdle()

	var pending int
	if err := h.ReadOnlyDB().QueryRow("SELECT COUNT(*) FROM actions WHERE status = 'pending'").Scan(&pending); err != nil {
		t.Fatalf("counting pending actions: %v", err)
	}
	if pending != 0 {
		t.Fatalf("pending actions after WaitIdle = %d, want 0", pending)
	}
	var actionStatus string
	if err := h.ReadOnlyDB().QueryRow("SELECT status FROM actions WHERE kind = 'create_check_request' ORDER BY id LIMIT 1").Scan(&actionStatus); err != nil {
		t.Fatalf("reading create_check_request action: %v", err)
	}
	if actionStatus != "done" {
		t.Fatalf("create_check_request action status = %q, want done", actionStatus)
	}
	var state string
	if err := h.ReadOnlyDB().QueryRow("SELECT state FROM segments WHERE id = ?", submitted.SegmentID).Scan(&state); err != nil {
		t.Fatalf("reading segment state: %v", err)
	}
	if state != "checking" {
		t.Fatalf("segment state = %q, want checking", state)
	}
}

// TestHarnessL3WaitIdleSyncFailure checks non-2xx train.sync responses fail WaitIdle with status, body and diagnostics.
func TestHarnessL3WaitIdleSyncFailure(t *testing.T) {
	h := NewHarness(t,
		WithTier(TierL3),
		WithRepoFixture("linear"),
		WithTimeout(20*time.Second),
		WithConfigOverride("train.poll-interval", 5*time.Second),
	)
	h.Start()
	h.WaitIdle()
	process := getL3Process(h)
	if process == nil {
		t.Fatal("L3 process state is missing after Start")
	}
	originalBaseURL := process.baseURL
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{name: "status 500", status: http.StatusInternalServerError, body: `{"type":"urn:merge-train:internal","title":"Internal Server Error","status":500,"detail":"sync failure body 500"}`},
		{name: "status 502", status: http.StatusBadGateway, body: `{"type":"urn:merge-train:github-error","title":"GitHub request failed","status":502,"detail":"sync failure body 502"}`},
		{name: "status 404", status: http.StatusNotFound, body: `{"type":"urn:merge-train:not-found","title":"target not found","status":404,"detail":"sync failure body 404"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			process.baseURL = server.URL
			defer func() { process.baseURL = originalBaseURL }()
			err := h.waitIdle()
			if err == nil {
				t.Fatalf("waitIdle succeeded after train.sync status %d, want error", tc.status)
			}
			message := err.Error()
			for _, want := range []string{strconv.Itoa(tc.status), tc.body, "== L3 serve diagnostics ==", "project: " + h.ProjectDir()} {
				if !strings.Contains(message, want) {
					t.Errorf("waitIdle error missing %q:\n%s", want, message)
				}
			}
		})
	}
}

// TestHarnessL3KillRestart checks SIGKILL leaves the process reaped, runtime record stale and Restart recovers.
func TestHarnessL3KillRestart(t *testing.T) {
	h := NewHarness(t,
		WithTier(TierL3),
		WithRepoFixture("linear"),
		WithTimeout(20*time.Second),
		WithConfigOverride("train.poll-interval", 5*time.Second),
	)
	h.Start()
	baseURL := h.BaseURL()
	projectDir := h.ProjectDir()
	fake := h.GitHub()
	repo := h.Repo()
	oldProcess := getL3Process(h)
	if oldProcess == nil {
		t.Fatal("L3 process state is missing after Start")
	}
	oldPID := oldProcess.pid()
	pauseBody := []byte(`{"reason":"maintenance","requested_by":"l3-test"}`)
	status, body := l3TestRequest(t, http.MethodPost, baseURL+"/api/v1/trains/main/pause", pauseBody)
	if status < 200 || status >= 300 {
		t.Fatalf("pause status = %d body=%s, want 2xx", status, body)
	}
	h.WaitIdle()
	recordedPID, err := readL3RuntimePID(projectDir)
	if err != nil || recordedPID != oldPID {
		t.Fatalf("runtime pid = %d (err %v), want %d", recordedPID, err, oldPID)
	}

	h.Kill("")
	if !oldProcess.exited() {
		t.Fatal("L3 process is still running after Kill")
	}
	if code := oldProcess.exitCode(); code == 0 {
		t.Fatalf("killed process exit code = %d, want signal termination", code)
	}
	if _, err := os.Stat(l3RuntimeRecordPath(projectDir)); err != nil {
		t.Fatalf("runtime.json after Kill: %v, want residual record", err)
	}

	h.Restart()
	if h.BaseURL() != baseURL {
		t.Fatalf("BaseURL after Restart = %q, want %q", h.BaseURL(), baseURL)
	}
	if h.ProjectDir() != projectDir || h.GitHub() != fake || h.Repo() != repo {
		t.Fatal("Restart replaced harness sandbox or substitutes")
	}
	newProcess := getL3Process(h)
	if newProcess == nil || newProcess.pid() == oldPID {
		t.Fatalf("new process = %v pid, old pid %d", newProcess, oldPID)
	}
	status, body = l3TestRequest(t, http.MethodGet, h.BaseURL()+"/ready", nil)
	if status != http.StatusOK {
		t.Fatalf("/ready after Restart = %d body=%s, want 200", status, body)
	}
	newPID, err := readL3RuntimePID(projectDir)
	if err != nil || newPID != newProcess.pid() {
		t.Fatalf("runtime pid after Restart = %d (err %v), want %d", newPID, err, newProcess.pid())
	}
	h.WaitIdle()
	var paused int
	if err := h.ReadOnlyDB().QueryRow("SELECT paused FROM targets WHERE target = ?", "main").Scan(&paused); err != nil {
		t.Fatalf("reading persisted target: %v", err)
	}
	if paused != 1 {
		t.Fatalf("target paused after Restart = %d, want 1", paused)
	}
}

// TestHarnessL3KillOnCallback checks Kill called from a KillOn callback kills and reaps the serve process.
func TestHarnessL3KillOnCallback(t *testing.T) {
	h := NewHarness(t,
		WithTier(TierL3),
		WithRepoFixture("linear"),
		WithTimeout(20*time.Second),
		WithConfigOverride("train.poll-interval", 5*time.Second),
	)
	h.Start()
	process := getL3Process(h)
	var stoppedBeforeReturn atomic.Bool
	h.GitHub().KillOn("GET /repos/example/project/actions/runners", func() {
		h.Kill("")
		stoppedBeforeReturn.Store(process.exited())
	})
	status, body := l3TestRequest(t, http.MethodGet, h.GitHub().URL()+"/repos/example/project/actions/runners", nil)
	if status != http.StatusOK {
		t.Fatalf("trigger status = %d, want 200; body=%s", status, body)
	}
	if !stoppedBeforeReturn.Load() {
		t.Fatal("Kill called from KillOn callback returned before the serve process stopped")
	}
	h.waitKillDone()
	if !process.exited() {
		t.Fatal("L3 process still running after KillOn callback")
	}
	h.Restart()
	status, body = l3TestRequest(t, http.MethodGet, h.BaseURL()+"/ready", nil)
	if status != http.StatusOK {
		t.Fatalf("/ready after Restart = %d body=%s, want 200", status, body)
	}
}

type l3TestHelper struct {
	cmd     *exec.Cmd
	process *l3Process
	stdout  *lockedBuffer
	stderr  *lockedBuffer
}

func startL3TestHelper(t *testing.T, mode string, extraEnv ...string) *l3TestHelper {
	t.Helper()
	command := exec.Command(os.Args[0], "-test.run=^TestTestkitHelperProcess$")
	command.Env = append([]string{"TESTKIT_HELPER_MODE=" + mode}, extraEnv...)
	stdout := &lockedBuffer{}
	stderr := &lockedBuffer{}
	command.Stdout = stdout
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatalf("starting helper process: %v", err)
	}
	process := newL3Process(command, stdout, stderr, l3ConfigInfo{
		address:      "helper",
		drainTimeout: 100 * time.Millisecond,
	})
	helper := &l3TestHelper{cmd: command, process: process, stdout: stdout, stderr: stderr}
	t.Cleanup(func() {
		if !process.exited() {
			_ = l3KillProcess(process, 2*time.Second)
		}
	})
	return helper
}

func (h *l3TestHelper) waitOutput(t *testing.T, buffer *lockedBuffer, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(buffer.String(), want) {
			return
		}
		if h.process.exited() {
			t.Fatalf("helper exited before output %q: stdout=%q stderr=%q", want, h.stdout.String(), h.stderr.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("helper did not output %q within timeout: stdout=%q stderr=%q", want, h.stdout.String(), h.stderr.String())
}

func (h *l3TestHelper) waitDone(t *testing.T, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-h.process.done:
	case <-timer.C:
		t.Fatalf("helper did not exit within %s", timeout)
	}
}

// TestHarnessL3StopDiagnostics checks graceful exit status, log availability and failure diagnostics.
func TestHarnessL3StopDiagnostics(t *testing.T) {
	t.Run("graceful stop", func(t *testing.T) {
		h := NewHarness(t,
			WithTier(TierL3),
			WithRepoFixture("linear"),
			WithTimeout(20*time.Second),
			WithConfigOverride("train.poll-interval", 5*time.Second),
		)
		h.Start()
		process := getL3Process(h)
		runtimePath := l3RuntimeRecordPath(h.ProjectDir())
		messages := h.stopMessages()
		if len(messages) > 0 {
			t.Fatalf("Stop reported issues:\n%s", strings.Join(messages, "\n"))
		}
		if code := process.exitCode(); code != 0 {
			t.Fatalf("serve exit code = %d, want 0\n%s", code, l3FailureDetails(h, process))
		}
		if _, err := os.Stat(runtimePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("runtime.json after Stop: %v", err)
		}
		logData, err := os.ReadFile(process.logPath)
		if err != nil {
			t.Fatalf("reading daemon log: %v", err)
		}
		if len(logData) == 0 {
			t.Fatal("daemon log is empty after graceful stop")
		}
	})

	t.Run("timeout fails", func(t *testing.T) {
		helper := startL3TestHelper(t, "ignore-term")
		helper.waitOutput(t, helper.stderr, "helper-ready")
		logPath := filepath.Join(t.TempDir(), "daemon.log")
		if err := os.WriteFile(logPath, []byte("log-marker\n"), 0o644); err != nil {
			t.Fatalf("writing log fixture: %v", err)
		}
		helper.process.logPath = logPath
		err := stopL3ProcessDeadline(nil, helper.process, 200*time.Millisecond)
		if err == nil {
			t.Fatal("stop timeout error = nil, want failure")
		}
		for _, fragment := range []string{"did not exit within", "drain-timeout", "helper-ready", "log-marker"} {
			if !strings.Contains(err.Error(), fragment) {
				t.Errorf("stop timeout error = %v, want fragment %q", err, fragment)
			}
		}
		if !helper.process.exited() {
			t.Fatal("helper process was not killed and reaped after timeout")
		}
	})

	t.Run("non-zero exit diagnosed", func(t *testing.T) {
		helper := startL3TestHelper(t, "exit",
			"TESTKIT_HELPER_CODE=7",
			"TESTKIT_HELPER_STDOUT=out-detail\n",
			"TESTKIT_HELPER_STDERR=boom-detail\n",
		)
		helper.waitDone(t, 5*time.Second)
		if code := helper.process.exitCode(); code != 7 {
			t.Fatalf("helper exit code = %d, want 7", code)
		}
		logPath := filepath.Join(t.TempDir(), "daemon.log")
		if err := os.WriteFile(logPath, []byte("daemon-marker\n"), 0o644); err != nil {
			t.Fatalf("writing log fixture: %v", err)
		}
		helper.process.logPath = logPath
		err := stopL3ProcessDeadline(nil, helper.process, time.Second)
		if err == nil {
			t.Fatal("stop on exited process error = nil, want failure")
		}
		for _, fragment := range []string{"exit code 7", "out-detail", "boom-detail", "daemon-marker"} {
			if !strings.Contains(err.Error(), fragment) {
				t.Errorf("non-zero exit error = %v, want fragment %q", err, fragment)
			}
		}
	})
}

// TestHarnessL3Parallel checks parallel L3 harnesses use distinct ports and directories without interference.
func TestHarnessL3Parallel(t *testing.T) {
	type harnessInfo struct {
		baseURL    string
		projectDir string
		port       int
	}
	var mu sync.Mutex
	seen := make([]harnessInfo, 0, 2)
	both := make(chan struct{})
	record := func(t *testing.T, current harnessInfo) []harnessInfo {
		t.Helper()
		mu.Lock()
		seen = append(seen, current)
		if len(seen) == 2 {
			close(both)
		}
		mu.Unlock()
		select {
		case <-both:
		case <-time.After(30 * time.Second):
			t.Fatal("timed out waiting for both parallel L3 harnesses to start")
		}
		mu.Lock()
		defer mu.Unlock()
		return append([]harnessInfo(nil), seen...)
	}
	for _, name := range []string{"alpha", "beta"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := NewHarness(t,
				WithTier(TierL3),
				WithRepoFixture("linear"),
				WithTimeout(30*time.Second),
				WithConfigOverride("train.poll-interval", 5*time.Second),
			)
			h.Start()
			parsed, err := url.Parse(h.BaseURL())
			if err != nil {
				t.Fatalf("parsing BaseURL %q: %v", h.BaseURL(), err)
			}
			port, err := strconv.Atoi(parsed.Port())
			if err != nil || port <= 0 {
				t.Fatalf("BaseURL %q port = %q (err %v), want non-zero", h.BaseURL(), parsed.Port(), err)
			}
			all := record(t, harnessInfo{baseURL: h.BaseURL(), projectDir: h.ProjectDir(), port: port})
			urls := map[string]bool{}
			ports := map[int]bool{}
			dirs := map[string]bool{}
			for _, item := range all {
				if urls[item.baseURL] || ports[item.port] || dirs[item.projectDir] {
					t.Fatalf("parallel L3 harnesses overlap: %+v", all)
				}
				urls[item.baseURL] = true
				ports[item.port] = true
				dirs[item.projectDir] = true
			}
			status, body := l3TestRequest(t, http.MethodGet, h.BaseURL()+"/ready", nil)
			if status != http.StatusOK {
				t.Fatalf("/ready = %d body=%s, want 200", status, body)
			}
			h.WaitIdle()
		})
	}
}

// TestHarnessL3WithBinary checks WithBinary selects an explicit executable.
func TestHarnessL3WithBinary(t *testing.T) {
	binary := BuildBinary(t)
	h := NewHarness(t,
		WithTier(TierL3),
		WithBinary(binary),
		WithRepoFixture("linear"),
		WithTimeout(20*time.Second),
		WithConfigOverride("train.poll-interval", 5*time.Second),
	)
	h.Start()
	process := getL3Process(h)
	if process == nil {
		t.Fatal("L3 process state is missing after Start")
	}
	if filepath.Clean(process.cmd.Path) != filepath.Clean(binary) {
		t.Fatalf("serve command path = %q, want WithBinary path %q", process.cmd.Path, binary)
	}
	status, body := l3TestRequest(t, http.MethodGet, h.BaseURL()+"/ready", nil)
	if status != http.StatusOK {
		t.Fatalf("/ready = %d body=%s, want 200", status, body)
	}
}

// TestHarnessL3WithBinaryMissing checks a missing WithBinary path fails Start with a setup error.
func TestHarnessL3WithBinaryMissing(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing-merge-train")
	h := NewHarness(t,
		WithTier(TierL3),
		WithBinary(missing),
		WithRepoFixture("linear"),
		WithTimeout(2*time.Second),
	)
	err := h.start()
	if err == nil {
		t.Fatal("start() with missing binary succeeded, want error")
	}
	if !strings.Contains(err.Error(), "setup") {
		t.Fatalf("start() error = %v, want setup failure", err)
	}
}

type l3PortReserveResult struct {
	reserved bool
	output   string
	err      error
}

func l3PortReserveCommand(port int) *exec.Cmd {
	command := exec.Command(os.Args[0], "-test.run=^TestTestkitHelperProcess$")
	command.Env = []string{
		"TESTKIT_HELPER_MODE=reserve-port",
		"TESTKIT_HELPER_PORT=" + strconv.Itoa(port),
		"TMPDIR=" + os.TempDir(),
	}
	return command
}

func l3PortReserveHelper(port int) (bool, string, error) {
	output, err := l3PortReserveCommand(port).CombinedOutput()
	if err == nil {
		return true, string(output), nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, string(output), nil
	}
	return false, string(output), err
}

// TestHarnessL3StopKeepsPortLock checks the L3 port lock stays held while stopping serve and is released once stop completes.
func TestHarnessL3StopKeepsPortLock(t *testing.T) {
	releaseFile := filepath.Join(t.TempDir(), "release-helper")
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			_ = os.WriteFile(releaseFile, []byte("release\n"), 0o600)
		})
	}

	var port int
	resultCh := make(chan l3PortReserveResult, 1)
	watcherDone := make(chan struct{})

	t.Run("cleanup", func(t *testing.T) {
		helper := startL3TestHelper(t, "hold-stop", "TESTKIT_HELPER_RELEASE_FILE="+releaseFile)
		helper.waitOutput(t, helper.stderr, "helper-ready")
		helper.process.drainTimeout = 40 * time.Second

		h := NewHarness(t,
			WithTier(TierL3),
			WithRepoFixture("linear"),
			WithTimeout(20*time.Second),
		)
		ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
		defer cancel()
		info, err := h.prepareL3Project(ctx, h.l3Binary())
		if err != nil {
			t.Fatalf("preparing L3 project: %v", err)
		}
		_, portText, err := net.SplitHostPort(info.address)
		if err != nil {
			t.Fatalf("parsing L3 listen address %q: %v", info.address, err)
		}
		port, err = strconv.Atoi(portText)
		if err != nil {
			t.Fatalf("parsing L3 listen port %q: %v", portText, err)
		}
		storeL3Process(h, helper.process)

		reserved, output, err := l3PortReserveHelper(port)
		if err != nil {
			t.Fatalf("reserving port %d before L3 stop: %v\n%s", port, err, output)
		}
		if reserved {
			t.Fatalf("port %d was reservable before L3 stop\n%s", port, output)
		}
		if !strings.Contains(output, "reserved by another test process") {
			t.Fatalf("reserve helper output before stop = %q, want lock contention", output)
		}

		watcherStarted := false
		defer func() {
			if !watcherStarted {
				release()
			}
		}()
		go func() {
			defer close(watcherDone)
			var result l3PortReserveResult
			deadline := time.Now().Add(10 * time.Second)
			for !strings.Contains(helper.stderr.String(), "stop-started") {
				if time.Now().After(deadline) {
					result.err = errors.New("helper did not report stop-started within timeout")
					release()
					resultCh <- result
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			reserved, output, err := l3PortReserveHelper(port)
			result = l3PortReserveResult{reserved: reserved, output: output, err: err}
			release()
			resultCh <- result
		}()
		watcherStarted = true
	})

	result := <-resultCh
	<-watcherDone
	if result.err != nil {
		t.Fatalf("reserving port %d during L3 stop: %v\n%s", port, result.err, result.output)
	}
	if result.reserved {
		t.Fatalf("port %d was reservable while L3 stop was in progress\n%s", port, result.output)
	}
	if !strings.Contains(result.output, "reserved by another test process") {
		t.Fatalf("reserve helper output while stopping = %q, want lock contention", result.output)
	}

	reserved, output, err := l3PortReserveHelper(port)
	if err != nil {
		t.Fatalf("reserving port %d after L3 stop: %v\n%s", port, err, output)
	}
	if !reserved {
		t.Fatalf("port %d was not reservable after L3 stop completed:\n%s", port, output)
	}
	if !strings.Contains(output, "reserved") {
		t.Fatalf("reserve helper output after stop = %q, want reserved", output)
	}
}
