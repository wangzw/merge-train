package l3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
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
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	yamlv3 "go.yaml.in/yaml/v3"

	_ "github.com/vislake/speed/pkg/db/sqlite"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/version"
)

const (
	hostLifecycleDefaultPortRangeStart = 41000
	hostLifecycleDefaultPortRangeEnd   = 41999
	hostLifecycleFrozenTime            = int64(1700000000)
)

const hostLifecycleConfigTemplate = `host:
  backup-keep: __BACKUP_KEEP__
  daemon: __DAEMON__
  mcp-client-name: __MCP_CLIENT_NAME__
log:
  level: info
  outputs:
    - to: file
      format: json
      path: .merge-train/logs/daemon.log
      max-size-mb: 100
      max-files: 10
      max-age-days: 30
http:
  listeners:
    loopback:
      address: 127.0.0.1:__PORT__
      drain-timeout: 40s
      write-timeout: 0s
  endpoints:
    api:
      listener: loopback
      prefixes: ["/api", "/mcp"]
      max-body-bytes: 1048576
    ops:
      listener: loopback
      prefixes: ["/health", "/ready", "/openapi.json"]
ops:
  endpoint: ops
mcp:
  max-result-bytes: 1048576
  max-event-bytes: 1048576
  servers:
    train:
      endpoint: api
      path: /mcp/train
db.sqlite:
  dsn: "file:.merge-train/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
github:
  owner: example
  repo: project
  base-url: https://api.github.com
observe:
  train-endpoint: api
  page-size: 200
  report-window: 24h
  metrics: true
  metrics-timeout: 2s
train:
  default-target: main
  allowed-targets: [main]
  train-capacity: 8
  poll-interval: 20s
  failure-timeout: 30m
`

func hostLifecycleRenderConfig(port, backupKeep int, daemon, clientName string) string {
	replacer := strings.NewReplacer(
		"__BACKUP_KEEP__", strconv.Itoa(backupKeep),
		"__DAEMON__", daemon,
		"__MCP_CLIENT_NAME__", clientName,
		"__PORT__", strconv.Itoa(port),
	)
	return replacer.Replace(hostLifecycleConfigTemplate)
}

type hostLifecycleEnv struct {
	t         *testing.T
	binary    string
	baseDir   string
	home      string
	xdg       string
	tmp       string
	gitConfig string
}

func newHostLifecycleEnv(t *testing.T) *hostLifecycleEnv {
	t.Helper()
	base := t.TempDir()
	env := &hostLifecycleEnv{
		t:         t,
		binary:    testkit.BuildBinary(t),
		baseDir:   base,
		home:      filepath.Join(base, "home"),
		xdg:       filepath.Join(base, "xdg"),
		tmp:       filepath.Join(base, "tmp"),
		gitConfig: filepath.Join(base, "gitconfig"),
	}
	for _, dir := range []string{env.home, env.xdg, env.tmp} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating isolated directory %s: %v", dir, err)
		}
	}
	if err := os.WriteFile(env.gitConfig, nil, 0o600); err != nil {
		t.Fatalf("creating isolated git configuration: %v", err)
	}
	return env
}

func (e *hostLifecycleEnv) env(extra ...string) []string {
	pathValue := os.Getenv("PATH")
	if pathValue == "" {
		pathValue = "/usr/local/bin:/usr/bin:/bin"
	}
	env := []string{
		"HOME=" + e.home,
		"XDG_CONFIG_HOME=" + e.xdg,
		"TMPDIR=" + e.tmp,
		"PATH=" + pathValue,
		"GIT_CONFIG_GLOBAL=" + e.gitConfig,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CEILING_DIRECTORIES=" + e.baseDir,
		"GIT_TERMINAL_PROMPT=0",
		"MERGE_TRAIN_GITHUB_TOKEN=host-lifecycle-token",
		"LC_ALL=C",
		"TZ=UTC",
	}
	return append(env, extra...)
}

func (e *hostLifecycleEnv) initProject(name string) string {
	e.t.Helper()
	root := filepath.Join(e.baseDir, name)
	if err := os.MkdirAll(root, 0o755); err != nil {
		e.t.Fatalf("creating project directory %s: %v", root, err)
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		e.t.Fatalf("resolving project directory %s: %v", root, err)
	}
	command := exec.Command("git", "init", "-q")
	command.Dir = resolved
	command.Env = e.env()
	output, err := command.CombinedOutput()
	if err != nil {
		e.t.Fatalf("initializing git project in %s: %v\n%s", resolved, err, output)
	}
	return resolved
}

func hostLifecycleRuntimeDir(projectDir string) string {
	return filepath.Join(projectDir, ".merge-train")
}

func hostLifecycleConfigPath(projectDir string) string {
	return filepath.Join(hostLifecycleRuntimeDir(projectDir), "config.yaml")
}

func hostLifecycleStateDBPath(projectDir string) string {
	return filepath.Join(hostLifecycleRuntimeDir(projectDir), "state.db")
}

func hostLifecycleFingerprintPath(projectDir string) string {
	return filepath.Join(hostLifecycleRuntimeDir(projectDir), "schema.fingerprint")
}

func hostLifecycleLockPath(projectDir string) string {
	return filepath.Join(hostLifecycleRuntimeDir(projectDir), "daemon.lock")
}

func hostLifecycleRuntimeRecordPath(projectDir string) string {
	return filepath.Join(hostLifecycleRuntimeDir(projectDir), "runtime.json")
}

func hostLifecycleMCPPath(projectDir string) string {
	return filepath.Join(projectDir, ".mcp.json")
}

func hostLifecycleBackupsDir(projectDir string) string {
	return filepath.Join(hostLifecycleRuntimeDir(projectDir), "backups")
}

func hostLifecycleLogsDir(projectDir string) string {
	return filepath.Join(hostLifecycleRuntimeDir(projectDir), "logs")
}

type hostLifecycleCLIResult struct {
	stdout string
	stderr string
	code   int
}

func (e *hostLifecycleEnv) runCLI(dir string, extraEnv []string, timeout time.Duration, args ...string) hostLifecycleCLIResult {
	e.t.Helper()
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	stdout, stderr, code, err := testkit.RunCLI(ctx, e.binary, dir, e.env(extraEnv...), args...)
	if err != nil {
		e.t.Fatalf("merge-train %s did not run to an exit status: %v\nstdout:\n%s\nstderr:\n%s",
			strings.Join(args, " "), err, stdout, stderr)
	}
	return hostLifecycleCLIResult{stdout: stdout, stderr: stderr, code: code}
}

func (e *hostLifecycleEnv) runProjectCommand(projectDir, configPath string, extraEnv []string, timeout time.Duration, command string, args ...string) hostLifecycleCLIResult {
	e.t.Helper()
	commandArgs := []string{"--project", projectDir, "--config", configPath, command}
	commandArgs = append(commandArgs, args...)
	return e.runCLI(projectDir, extraEnv, timeout, commandArgs...)
}

func (e *hostLifecycleEnv) setup(projectDir string, extraEnv []string, flags ...string) hostLifecycleCLIResult {
	e.t.Helper()
	return e.runProjectCommand(projectDir, hostLifecycleConfigPath(projectDir), extraEnv, 30*time.Second, "setup", flags...)
}

func hostLifecycleRequireSuccess(t *testing.T, label string, result hostLifecycleCLIResult) {
	t.Helper()
	if result.code != 0 {
		t.Fatalf("%s exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", label, result.code, result.stdout, result.stderr)
	}
}

func hostLifecycleRequireFailure(t *testing.T, label string, result hostLifecycleCLIResult, wantCode int, stderrFragments ...string) {
	t.Helper()
	if result.code != wantCode {
		t.Fatalf("%s exit code = %d, want %d\nstdout:\n%s\nstderr:\n%s", label, result.code, wantCode, result.stdout, result.stderr)
	}
	for _, fragment := range stderrFragments {
		if !strings.Contains(result.stderr, fragment) {
			t.Errorf("%s stderr = %q, want fragment %q", label, result.stderr, fragment)
		}
	}
}

func hostLifecycleReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return data
}

func hostLifecycleWriteFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating directory for %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

func hostLifecycleRequireMissing(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("%s exists or cannot be inspected: %v", path, err)
	}
}

func hostLifecycleRequireFile(t *testing.T, path string) fs.FileInfo {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if info.IsDir() {
		t.Fatalf("%s is a directory, want a file", path)
	}
	return info
}

func hostLifecycleRequireDir(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", path)
	}
}

func hostLifecycleRequireMode(t *testing.T, path string, want fs.FileMode) {
	t.Helper()
	info := hostLifecycleRequireFile(t, path)
	if info.Mode().Perm() != want {
		t.Fatalf("%s mode = %o, want %04o", path, info.Mode().Perm(), want)
	}
}

type hostLifecycleFileState struct {
	exists  bool
	data    []byte
	mode    fs.FileMode
	modTime time.Time
}

func hostLifecycleStateOf(t *testing.T, path string) hostLifecycleFileState {
	t.Helper()
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return hostLifecycleFileState{}
	}
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return hostLifecycleFileState{exists: true, data: data, mode: info.Mode().Perm(), modTime: info.ModTime()}
}

func hostLifecycleFreeze(t *testing.T, path string) {
	t.Helper()
	old := time.Unix(hostLifecycleFrozenTime, 0)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatalf("setting modification time on %s: %v", path, err)
	}
}

func hostLifecycleFreezeState(t *testing.T, path string) hostLifecycleFileState {
	t.Helper()
	hostLifecycleFreeze(t, path)
	return hostLifecycleStateOf(t, path)
}

func hostLifecycleRequireUnchanged(t *testing.T, path string, want hostLifecycleFileState) {
	t.Helper()
	got := hostLifecycleStateOf(t, path)
	if got.exists != want.exists {
		t.Fatalf("%s existence changed: got %v, want %v", path, got.exists, want.exists)
	}
	if !want.exists {
		return
	}
	if !bytes.Equal(got.data, want.data) {
		t.Fatalf("%s content changed:\nbefore: %q\nafter: %q", path, want.data, got.data)
	}
	if got.mode != want.mode {
		t.Fatalf("%s mode changed: got %o, want %o", path, got.mode, want.mode)
	}
	if !got.modTime.Equal(want.modTime) {
		t.Fatalf("%s modification time changed: got %v, want %v", path, got.modTime, want.modTime)
	}
}

func hostLifecycleFreezeTree(t *testing.T, root string) {
	t.Helper()
	old := time.Unix(hostLifecycleFrozenTime, 0)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if entry.IsDir() && (rel == ".git" || strings.HasPrefix(filepath.ToSlash(rel), ".git/")) {
			return filepath.SkipDir
		}
		if entry.IsDir() {
			return nil
		}
		return os.Chtimes(path, old, old)
	})
	if err != nil {
		t.Fatalf("freezing tree %s: %v", root, err)
	}
}

func hostLifecycleTreeSnapshot(t *testing.T, root string) []string {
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
		if entry.IsDir() && (rel == ".git" || strings.HasPrefix(rel, ".git/")) {
			return filepath.SkipDir
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		switch {
		case entry.IsDir():
			entries = append(entries, fmt.Sprintf("d %s %04o %d", rel, info.Mode().Perm(), info.ModTime().UnixNano()))
		case entry.Type()&fs.ModeSymlink != 0:
			target, err := os.Readlink(path)
			if err != nil {
				return err
			}
			entries = append(entries, fmt.Sprintf("l %s %s %d", rel, target, info.ModTime().UnixNano()))
		default:
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			entries = append(entries, fmt.Sprintf("f %s %04o %d %s", rel, info.Mode().Perm(), info.ModTime().UnixNano(), hex.EncodeToString(sum[:])))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("snapshotting tree %s: %v", root, err)
	}
	sort.Strings(entries)
	return entries
}

func hostLifecycleParseConfig(t *testing.T, path string) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := yamlv3.Unmarshal(hostLifecycleReadFile(t, path), &doc); err != nil {
		t.Fatalf("decoding YAML configuration %s: %v", path, err)
	}
	if doc == nil {
		t.Fatalf("configuration %s is empty", path)
	}
	return doc
}

func hostLifecycleLookup(t *testing.T, doc map[string]any, keys ...string) any {
	t.Helper()
	var current any = doc
	for i, key := range keys {
		section, ok := current.(map[string]any)
		if !ok {
			t.Fatalf("configuration path %v: %s is not a mapping", keys, strings.Join(keys[:i], "."))
		}
		value, ok := section[key]
		if !ok {
			t.Fatalf("configuration path %v: missing %s", keys, strings.Join(keys[:i+1], "."))
		}
		current = value
	}
	return current
}

func hostLifecycleStringAt(t *testing.T, doc map[string]any, keys ...string) string {
	t.Helper()
	value := hostLifecycleLookup(t, doc, keys...)
	text, ok := value.(string)
	if !ok {
		t.Fatalf("configuration value %v = %#v, want string", keys, value)
	}
	return text
}

func hostLifecycleIntAt(t *testing.T, doc map[string]any, keys ...string) int {
	t.Helper()
	value := hostLifecycleLookup(t, doc, keys...)
	switch number := value.(type) {
	case int:
		return number
	case int64:
		return int(number)
	case uint64:
		return int(number)
	default:
		t.Fatalf("configuration value %v = %#v, want integer", keys, value)
		return 0
	}
}

func hostLifecycleConfigAddress(t *testing.T, configPath string) string {
	t.Helper()
	doc := hostLifecycleParseConfig(t, configPath)
	return hostLifecycleStringAt(t, doc, "http", "listeners", "loopback", "address")
}

func hostLifecycleConfigPort(t *testing.T, configPath string) int {
	t.Helper()
	address := hostLifecycleConfigAddress(t, configPath)
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatalf("configuration address %q: %v", address, err)
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		t.Fatalf("configuration address %q is not loopback", address)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		t.Fatalf("configuration address %q has invalid port %q", address, portText)
	}
	return port
}

func hostLifecycleReplace(t *testing.T, text, old, replacement string) string {
	t.Helper()
	if count := strings.Count(text, old); count != 1 {
		t.Fatalf("expected exactly one occurrence of %q, found %d", old, count)
	}
	return strings.Replace(text, old, replacement, 1)
}

func hostLifecycleMutateConfig(t *testing.T, configPath string, mutate func(string) string) string {
	t.Helper()
	current := string(hostLifecycleReadFile(t, configPath))
	next := mutate(current)
	if err := os.WriteFile(configPath, []byte(next), 0o644); err != nil {
		t.Fatalf("writing mutated configuration %s: %v", configPath, err)
	}
	return next
}

var hostLifecyclePortCounter atomic.Uint64

func hostLifecycleFreePort(t *testing.T) int {
	t.Helper()
	base := uint64(os.Getpid())*131 + 7919
	for attempt := 0; attempt < 9000; attempt++ {
		port := 20000 + int((base+hostLifecyclePortCounter.Add(1))%9000)
		listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue
		}
		_ = listener.Close()
		return port
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving loopback port: %v", err)
	}
	defer func() { _ = listener.Close() }()
	address, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("listener address %T, want *net.TCPAddr", listener.Addr())
	}
	return address.Port
}

func hostLifecycleFreePortAvoiding(t *testing.T, excluded ...int) int {
	t.Helper()
	for {
		port := hostLifecycleFreePort(t)
		conflict := false
		for _, other := range excluded {
			if port == other {
				conflict = true
				break
			}
		}
		if !conflict {
			return port
		}
	}
}

func hostLifecycleOccupyPort(t *testing.T) (int, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupying loopback port: %v", err)
	}
	address, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		_ = listener.Close()
		t.Fatalf("listener address %T, want *net.TCPAddr", listener.Addr())
	}
	return address.Port, func() { _ = listener.Close() }
}

func hostLifecycleDecodeJSON(t *testing.T, data []byte) any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("decoding JSON %q: %v", data, err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		t.Fatalf("JSON %q contains trailing data", data)
	}
	return value
}

func hostLifecycleMCPServers(t *testing.T, path string) (map[string]any, map[string]any) {
	t.Helper()
	data := hostLifecycleReadFile(t, path)
	if len(data) == 0 || data[len(data)-1] != '\n' {
		t.Fatalf("%s does not end with a newline: %q", path, data)
	}
	topValue := hostLifecycleDecodeJSON(t, data)
	top, ok := topValue.(map[string]any)
	if !ok {
		t.Fatalf("%s top-level JSON value is %T, want object", path, topValue)
	}
	serversValue, ok := top["mcpServers"]
	if !ok {
		t.Fatalf("%s has no mcpServers key", path)
	}
	servers, ok := serversValue.(map[string]any)
	if !ok {
		t.Fatalf("%s mcpServers is %T, want object", path, serversValue)
	}
	return top, servers
}

func hostLifecycleRequireMCPServer(t *testing.T, path, clientName, wantURL string) {
	t.Helper()
	_, servers := hostLifecycleMCPServers(t, path)
	entryValue, ok := servers[clientName]
	if !ok {
		t.Fatalf("%s has no mcpServers.%s entry: %v", path, clientName, servers)
	}
	entry, ok := entryValue.(map[string]any)
	if !ok {
		t.Fatalf("%s mcpServers.%s is %T, want object", path, clientName, entryValue)
	}
	if len(entry) != 2 {
		t.Fatalf("%s mcpServers.%s fields = %v, want exactly type and url", path, clientName, entry)
	}
	if entry["type"] != "http" || entry["url"] != wantURL {
		t.Fatalf("%s mcpServers.%s = %v, want type http and url %q", path, clientName, entry, wantURL)
	}
}

func hostLifecycleSQLiteDSN(path string) string {
	absolute, err := filepath.Abs(path)
	if err != nil {
		absolute = filepath.Clean(path)
	}
	locator := url.URL{Scheme: "file", Path: absolute}
	return locator.String() + "?_pragma=busy_timeout(5000)"
}

func hostLifecycleSQLiteOpen(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("speed-db-sqlite", hostLifecycleSQLiteDSN(path))
	if err != nil {
		t.Fatalf("opening SQLite database %s: %v", path, err)
	}
	db.SetMaxOpenConns(1)
	return db
}

func hostLifecycleSQLiteExec(t *testing.T, path string, statements ...string) {
	t.Helper()
	db := hostLifecycleSQLiteOpen(t, path)
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			_ = db.Close()
			t.Fatalf("executing %q on %s: %v", statement, path, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("closing SQLite database %s: %v", path, err)
	}
}

func hostLifecycleSQLiteVacuum(t *testing.T, source, target string) {
	t.Helper()
	db := hostLifecycleSQLiteOpen(t, source)
	escaped := strings.ReplaceAll(target, "'", "''")
	if _, err := db.Exec("VACUUM INTO '" + escaped + "'"); err != nil {
		_ = db.Close()
		t.Fatalf("vacuuming %s into %s: %v", source, target, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("closing SQLite database %s: %v", source, err)
	}
}

func hostLifecycleSQLiteStrings(t *testing.T, path, query string) []string {
	t.Helper()
	db := hostLifecycleSQLiteOpen(t, path)
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("closing SQLite database %s: %v", path, err)
		}
	}()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("querying %s: %v", path, err)
	}
	defer func() { _ = rows.Close() }()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			t.Fatalf("scanning query result from %s: %v", path, err)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading query result from %s: %v", path, err)
	}
	return values
}

func hostLifecycleSQLiteTables(t *testing.T, path string) []string {
	t.Helper()
	return hostLifecycleSQLiteStrings(t, path, "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
}

func hostLifecycleSQLiteMigrationRecords(t *testing.T, path string) []string {
	t.Helper()
	return hostLifecycleSQLiteStrings(t, path, "SELECT module || ':' || file FROM db_migrations ORDER BY module, file")
}

func hostLifecycleRequireSQLiteIntegrity(t *testing.T, path string) {
	t.Helper()
	results := hostLifecycleSQLiteStrings(t, path, "PRAGMA integrity_check")
	if len(results) != 1 || results[0] != "ok" {
		t.Fatalf("SQLite integrity check of %s = %v, want [ok]", path, results)
	}
}

func hostLifecycleRequireTrainTables(t *testing.T, path string) {
	t.Helper()
	tables := hostLifecycleSQLiteTables(t, path)
	want := []string{"targets", "segments", "runs", "check_runs", "failures", "actions", "events"}
	for _, table := range want {
		found := false
		for _, got := range tables {
			if got == table {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("SQLite database %s tables = %v, missing %q", path, tables, table)
		}
	}
}

func hostLifecycleBackupNames(t *testing.T, projectDir string) []string {
	t.Helper()
	entries, err := os.ReadDir(hostLifecycleBackupsDir(projectDir))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("reading backups directory: %v", err)
	}
	var names []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "state-") && strings.HasSuffix(entry.Name(), ".db") {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	return names
}

type hostLifecycleBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *hostLifecycleBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *hostLifecycleBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type hostLifecycleServeProcess struct {
	cmd     *exec.Cmd
	stdout  *hostLifecycleBuffer
	stderr  *hostLifecycleBuffer
	done    chan struct{}
	mu      sync.Mutex
	waitErr error
}

func (e *hostLifecycleEnv) startServe(projectDir, configPath string, extraEnv ...string) *hostLifecycleServeProcess {
	e.t.Helper()
	command := exec.Command(e.binary, "--project", projectDir, "--config", configPath, "serve")
	command.Dir = projectDir
	command.Env = e.env(extraEnv...)
	stdout := &hostLifecycleBuffer{}
	stderr := &hostLifecycleBuffer{}
	command.Stdout = stdout
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		e.t.Fatalf("starting merge-train serve: %v", err)
	}
	process := &hostLifecycleServeProcess{cmd: command, stdout: stdout, stderr: stderr, done: make(chan struct{})}
	go func() {
		err := command.Wait()
		process.mu.Lock()
		process.waitErr = err
		process.mu.Unlock()
		close(process.done)
	}()
	e.t.Cleanup(func() {
		process.kill()
	})
	return process
}

func (p *hostLifecycleServeProcess) exitResult() (int, bool) {
	select {
	case <-p.done:
		p.mu.Lock()
		err := p.waitErr
		p.mu.Unlock()
		if err == nil {
			return 0, true
		}
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return exitErr.ExitCode(), true
		}
		return -1, true
	default:
		return 0, false
	}
}

func (p *hostLifecycleServeProcess) signal(t *testing.T, sig os.Signal) {
	t.Helper()
	if err := p.cmd.Process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("sending %s to merge-train serve pid %d: %v", sig, p.cmd.Process.Pid, err)
	}
}

func (p *hostLifecycleServeProcess) waitExit(timeout time.Duration) (int, bool) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-p.done:
		code, _ := p.exitResult()
		return code, true
	case <-timer.C:
		return 0, false
	}
}

func (p *hostLifecycleServeProcess) mustWaitExit(t *testing.T, timeout time.Duration) int {
	t.Helper()
	code, exited := p.waitExit(timeout)
	if !exited {
		t.Fatalf("merge-train serve pid %d did not exit within %s\n%s", p.cmd.Process.Pid, timeout, p.diagnostics())
	}
	return code
}

func (p *hostLifecycleServeProcess) diagnostics() string {
	code, exited := p.exitResult()
	return fmt.Sprintf("pid: %d\nexited: %v (code %d)\nstdout:\n%s\nstderr:\n%s",
		p.cmd.Process.Pid, exited, code, p.stdout.String(), p.stderr.String())
}

func (p *hostLifecycleServeProcess) kill() {
	if _, exited := p.exitResult(); exited {
		return
	}
	_ = p.cmd.Process.Kill()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case <-p.done:
	case <-timer.C:
	}
}

func hostLifecycleHTTPClient(timeout time.Duration) *http.Client {
	transport := &http.Transport{Proxy: nil}
	if timeout > 0 {
		return &http.Client{Transport: transport, Timeout: timeout}
	}
	return &http.Client{Transport: transport}
}

func hostLifecycleWaitReady(t *testing.T, process *hostLifecycleServeProcess, baseURL string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	client := hostLifecycleHTTPClient(500 * time.Millisecond)
	defer client.CloseIdleConnections()
	var lastErr error
	for {
		if code, exited := process.exitResult(); exited {
			t.Fatalf("merge-train serve exited before /ready with code %d\n%s", code, process.diagnostics())
		}
		request, err := http.NewRequest("GET", baseURL+"/ready", nil)
		if err == nil {
			response, requestErr := client.Do(request)
			if requestErr == nil {
				_, _ = io.Copy(io.Discard, response.Body)
				_ = response.Body.Close()
				if response.StatusCode == 200 {
					return
				}
				lastErr = fmt.Errorf("status %d", response.StatusCode)
			} else {
				lastErr = requestErr
			}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("merge-train serve did not become ready within %s: %v\n%s", timeout, lastErr, process.diagnostics())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func hostLifecycleCommandLine(projectDir, configPath string, command string, args ...string) []string {
	line := []string{"--project", projectDir, "--config", configPath, command}
	return append(line, args...)
}

// TestHostLifecycleVersion checks that version prints the program name and version without a project.
func TestHostLifecycleVersion(t *testing.T) {
	env := newHostLifecycleEnv(t)
	dir := filepath.Join(env.baseDir, "empty")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating empty directory: %v", err)
	}
	result := env.runCLI(dir, nil, 15*time.Second, "version")
	hostLifecycleRequireSuccess(t, "version", result)
	want := "merge-train " + version.Version + "\n"
	if result.stdout != want {
		t.Errorf("version stdout = %q, want %q", result.stdout, want)
	}
	if result.stderr != "" {
		t.Errorf("version stderr = %q, want empty", result.stderr)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading version directory: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("version created entries in working directory: %v", entries)
	}
}

// TestHostLifecycleSetupTemplateAndPorts checks setup layout, template, port allocation, flags and port failures.
func TestHostLifecycleSetupTemplateAndPorts(t *testing.T) {
	t.Run("default template and allocation", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("demo-project")
		result := env.setup(project, nil)
		hostLifecycleRequireSuccess(t, "setup", result)
		if result.stdout != "" {
			t.Errorf("setup stdout = %q, want empty for --daemon none", result.stdout)
		}

		runtimeDir := hostLifecycleRuntimeDir(project)
		for _, dir := range []string{runtimeDir, hostLifecycleLogsDir(project), hostLifecycleBackupsDir(project), filepath.Join(runtimeDir, "tmp"), filepath.Join(runtimeDir, "worktrees")} {
			hostLifecycleRequireDir(t, dir)
		}
		for _, file := range []string{
			filepath.Join(runtimeDir, ".gitignore"),
			hostLifecycleConfigPath(project),
			hostLifecycleStateDBPath(project),
			hostLifecycleFingerprintPath(project),
			hostLifecycleLockPath(project),
			hostLifecycleMCPPath(project),
		} {
			hostLifecycleRequireFile(t, file)
		}
		hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))
		if got := string(hostLifecycleReadFile(t, filepath.Join(runtimeDir, ".gitignore"))); got != "*\n!.gitignore\n" {
			t.Errorf(".gitignore = %q, want %q", got, "*\n!.gitignore\n")
		}
		if backups := hostLifecycleBackupNames(t, project); len(backups) != 0 {
			t.Errorf("backups = %v, want none", backups)
		}

		port := hostLifecycleConfigPort(t, hostLifecycleConfigPath(project))
		if port < hostLifecycleDefaultPortRangeStart || port > hostLifecycleDefaultPortRangeEnd {
			t.Errorf("allocated port = %d, want in %d-%d", port, hostLifecycleDefaultPortRangeStart, hostLifecycleDefaultPortRangeEnd)
		}
		wantConfig := hostLifecycleRenderConfig(port, 5, "none", "merge-train")
		if got := string(hostLifecycleReadFile(t, hostLifecycleConfigPath(project))); got != wantConfig {
			t.Errorf("config = %q, want template %q", got, wantConfig)
		}
		doc := hostLifecycleParseConfig(t, hostLifecycleConfigPath(project))
		for _, check := range []struct {
			keys []string
			want any
		}{
			{[]string{"host", "backup-keep"}, 5},
			{[]string{"host", "daemon"}, "none"},
			{[]string{"host", "mcp-client-name"}, "merge-train"},
			{[]string{"http", "listeners", "loopback", "drain-timeout"}, "40s"},
			{[]string{"http", "listeners", "loopback", "write-timeout"}, "0s"},
			{[]string{"mcp", "max-result-bytes"}, 1048576},
			{[]string{"mcp", "max-event-bytes"}, 1048576},
			{[]string{"observe", "metrics"}, true},
			{[]string{"train", "poll-interval"}, "20s"},
		} {
			got := hostLifecycleLookup(t, doc, check.keys...)
			if !reflect.DeepEqual(got, check.want) {
				t.Errorf("config %v = %#v, want %#v", check.keys, got, check.want)
			}
		}

		listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			t.Errorf("allocated port %d is not bindable after setup: %v", port, err)
		} else {
			_ = listener.Close()
		}

		wantMCP := fmt.Sprintf("{\n  \"mcpServers\": {\n    \"merge-train\": {\n      \"type\": \"http\",\n      \"url\": \"http://127.0.0.1:%d/mcp/train\"\n    }\n  }\n}\n", port)
		if got := string(hostLifecycleReadFile(t, hostLifecycleMCPPath(project))); got != wantMCP {
			t.Errorf(".mcp.json = %q, want %q", got, wantMCP)
		}
		hostLifecycleRequireMode(t, hostLifecycleMCPPath(project), 0o644)
		hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(project), "merge-train", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port))

		fingerprint := strings.TrimSpace(string(hostLifecycleReadFile(t, hostLifecycleFingerprintPath(project))))
		if !regexp.MustCompile(`^sha256:[0-9a-f]{64}$`).MatchString(fingerprint) {
			t.Errorf("schema fingerprint = %q, want sha256 hex", fingerprint)
		}
		if got := string(hostLifecycleReadFile(t, hostLifecycleFingerprintPath(project))); got != fingerprint+"\n" {
			t.Errorf("schema fingerprint file = %q, want single line with newline", got)
		}

		dbPath := hostLifecycleStateDBPath(project)
		hostLifecycleRequireSQLiteIntegrity(t, dbPath)
		hostLifecycleRequireTrainTables(t, dbPath)
		records := hostLifecycleSQLiteMigrationRecords(t, dbPath)
		for _, want := range []string{"train:0001_init.sql", "train:0002_check_runs_segment.sql"} {
			found := false
			for _, got := range records {
				if got == want {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("db_migrations = %v, missing %q", records, want)
			}
		}
	})

	t.Run("global config port range and defaults", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("global-project")
		port := hostLifecycleFreePort(t)
		globalPath := filepath.Join(env.baseDir, "global.yaml")
		hostLifecycleWriteFile(t, globalPath, []byte(fmt.Sprintf("host:\n  port-range: \"%d-%d\"\n  backup-keep: 3\n  daemon: none\n  mcp-client-name: global-client\n", port, port)))
		result := env.setup(project, []string{"MERGE_TRAIN_GLOBAL_CONFIG=" + globalPath})
		hostLifecycleRequireSuccess(t, "setup with global config", result)
		if got := hostLifecycleConfigPort(t, hostLifecycleConfigPath(project)); got != port {
			t.Errorf("configured port = %d, want %d from global port-range", got, port)
		}
		wantConfig := hostLifecycleRenderConfig(port, 3, "none", "global-client")
		if got := string(hostLifecycleReadFile(t, hostLifecycleConfigPath(project))); got != wantConfig {
			t.Errorf("config = %q, want template from global defaults %q", got, wantConfig)
		}
		hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(project), "global-client", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port))
		doc := hostLifecycleParseConfig(t, hostLifecycleConfigPath(project))
		if got := hostLifecycleIntAt(t, doc, "host", "backup-keep"); got != 3 {
			t.Errorf("host.backup-keep = %d, want 3", got)
		}
	})

	t.Run("explicit port", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("explicit-port-project")
		port := hostLifecycleFreePort(t)
		result := env.setup(project, nil, "--port", strconv.Itoa(port), "--mcp=false", "--daemon", "none")
		hostLifecycleRequireSuccess(t, "setup with explicit port", result)
		if got := hostLifecycleConfigPort(t, hostLifecycleConfigPath(project)); got != port {
			t.Errorf("configured port = %d, want %d", got, port)
		}
		wantConfig := hostLifecycleRenderConfig(port, 5, "none", "merge-train")
		if got := string(hostLifecycleReadFile(t, hostLifecycleConfigPath(project))); got != wantConfig {
			t.Errorf("config = %q, want %q", got, wantConfig)
		}
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
	})

	t.Run("setup port-in-use new project", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("port-in-use-new")
		occupied, release := hostLifecycleOccupyPort(t)
		defer release()
		result := env.setup(project, nil, "--port", strconv.Itoa(occupied), "--mcp=true", "--daemon", "none")
		hostLifecycleRequireFailure(t, "setup port-in-use", result, 1, "port-in-use", fmt.Sprintf("127.0.0.1:%d", occupied))
		hostLifecycleRequireMissing(t, hostLifecycleConfigPath(project))
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
		hostLifecycleRequireDir(t, hostLifecycleRuntimeDir(project))
	})

	t.Run("setup port-in-use existing project preserves config", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("port-in-use-existing")
		initial := env.setup(project, nil, "--daemon", "none", "--mcp=true")
		hostLifecycleRequireSuccess(t, "initial setup", initial)
		configState := hostLifecycleFreezeState(t, hostLifecycleConfigPath(project))
		mcpState := hostLifecycleFreezeState(t, hostLifecycleMCPPath(project))
		occupied, release := hostLifecycleOccupyPort(t)
		defer release()
		result := env.setup(project, nil, "--port", strconv.Itoa(occupied), "--mcp=true")
		hostLifecycleRequireFailure(t, "setup port-in-use", result, 1, "port-in-use", fmt.Sprintf("127.0.0.1:%d", occupied))
		hostLifecycleRequireUnchanged(t, hostLifecycleConfigPath(project), configState)
		hostLifecycleRequireUnchanged(t, hostLifecycleMCPPath(project), mcpState)
	})

	t.Run("setup port-exhausted", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("port-exhausted-project")
		occupied, release := hostLifecycleOccupyPort(t)
		defer release()
		globalPath := filepath.Join(env.baseDir, "global.yaml")
		hostLifecycleWriteFile(t, globalPath, []byte(fmt.Sprintf("host:\n  port-range: \"%d-%d\"\n", occupied, occupied)))
		result := env.setup(project, []string{"MERGE_TRAIN_GLOBAL_CONFIG=" + globalPath})
		hostLifecycleRequireFailure(t, "setup port-exhausted", result, 2, "port-exhausted", fmt.Sprintf("%d-%d", occupied, occupied))
		hostLifecycleRequireMissing(t, hostLifecycleConfigPath(project))
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
		hostLifecycleRequireDir(t, hostLifecycleRuntimeDir(project))
	})

	t.Run("serve port-in-use", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("serve-port-in-use")
		port := hostLifecycleFreePort(t)
		globalPath := filepath.Join(env.baseDir, "global.yaml")
		hostLifecycleWriteFile(t, globalPath, []byte("host:\n  backup-keep: 1\n"))
		setupResult := env.setup(project, []string{"MERGE_TRAIN_GLOBAL_CONFIG=" + globalPath}, "--port", strconv.Itoa(port), "--mcp=false", "--daemon", "none")
		hostLifecycleRequireSuccess(t, "setup", setupResult)
		occupied, release := hostLifecycleOccupyPort(t)
		defer release()
		body := hostLifecycleMutateConfig(t, hostLifecycleConfigPath(project), func(text string) string {
			return hostLifecycleReplace(t, text, fmt.Sprintf("address: 127.0.0.1:%d", port), fmt.Sprintf("address: 127.0.0.1:%d", occupied))
		})
		configState := hostLifecycleFreezeState(t, hostLifecycleConfigPath(project))
		result := env.runProjectCommand(project, hostLifecycleConfigPath(project), nil, 15*time.Second, "serve")
		hostLifecycleRequireFailure(t, "serve port-in-use", result, 1, "port-in-use")
		if !strings.Contains(result.stderr, "address already in use") && !strings.Contains(result.stderr, "bind") {
			t.Errorf("serve port-in-use stderr = %q, want original bind error", result.stderr)
		}
		hostLifecycleRequireUnchanged(t, hostLifecycleConfigPath(project), configState)
		if got := string(hostLifecycleReadFile(t, hostLifecycleConfigPath(project))); got != body {
			t.Errorf("configuration = %q, want unchanged %q", got, body)
		}
		hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))
	})
}

// TestHostLifecycleSetupIdempotent checks repeated setup leaves config, MCP registration, fingerprint and migrations unchanged.
func TestHostLifecycleSetupIdempotent(t *testing.T) {
	env := newHostLifecycleEnv(t)
	project := env.initProject("idempotent-project")
	first := env.setup(project, nil, "--port", strconv.Itoa(hostLifecycleFreePort(t)), "--mcp=true", "--daemon", "none")
	hostLifecycleRequireSuccess(t, "first setup", first)
	configState := hostLifecycleFreezeState(t, hostLifecycleConfigPath(project))
	mcpState := hostLifecycleFreezeState(t, hostLifecycleMCPPath(project))
	fingerprintBefore := hostLifecycleReadFile(t, hostLifecycleFingerprintPath(project))
	recordsBefore := hostLifecycleSQLiteMigrationRecords(t, hostLifecycleStateDBPath(project))
	time.Sleep(20 * time.Millisecond)

	second := env.setup(project, nil)
	hostLifecycleRequireSuccess(t, "second setup", second)
	hostLifecycleRequireUnchanged(t, hostLifecycleConfigPath(project), configState)
	hostLifecycleRequireUnchanged(t, hostLifecycleMCPPath(project), mcpState)
	if fingerprintAfter := hostLifecycleReadFile(t, hostLifecycleFingerprintPath(project)); !bytes.Equal(fingerprintAfter, fingerprintBefore) {
		t.Errorf("schema fingerprint changed: before %q after %q", fingerprintBefore, fingerprintAfter)
	}
	if records := hostLifecycleSQLiteMigrationRecords(t, hostLifecycleStateDBPath(project)); !reflect.DeepEqual(records, recordsBefore) {
		t.Errorf("db_migrations = %v, want unchanged %v", records, recordsBefore)
	}
	if backups := hostLifecycleBackupNames(t, project); len(backups) != 0 {
		t.Errorf("backups = %v, want none", backups)
	}
}

// TestHostLifecycleSetupSelectiveFlagsAndForce checks selective flags preserve other keys while force rewrites the template.
func TestHostLifecycleSetupSelectiveFlagsAndForce(t *testing.T) {
	env := newHostLifecycleEnv(t)
	project := env.initProject("flags-project")
	initialPort := hostLifecycleFreePort(t)
	initial := env.setup(project, nil, "--port", strconv.Itoa(initialPort), "--mcp=true", "--daemon", "none")
	hostLifecycleRequireSuccess(t, "initial setup", initial)

	hostLifecycleMutateConfig(t, hostLifecycleConfigPath(project), func(text string) string {
		text = hostLifecycleReplace(t, text, "backup-keep: 5", "backup-keep: 3")
		text = hostLifecycleReplace(t, text, "level: info", "level: debug")
		text = hostLifecycleReplace(t, text, "owner: example", "owner: acme")
		text = hostLifecycleReplace(t, text, "poll-interval: 20s", "poll-interval: 99s")
		return text
	})

	selectivePort := hostLifecycleFreePort(t)
	selective := env.setup(project, nil, "--port", strconv.Itoa(selectivePort), "--daemon", "systemd", "--client-name", "custom-client", "--mcp=true")
	hostLifecycleRequireSuccess(t, "selective setup", selective)
	slug := hostLifecycleSlug(project)
	if !strings.Contains(selective.stdout, "systemctl --user enable --now "+slug+".service") {
		t.Errorf("selective setup stdout = %q, want systemd enable command", selective.stdout)
	}
	doc := hostLifecycleParseConfig(t, hostLifecycleConfigPath(project))
	for _, check := range []struct {
		keys []string
		want any
	}{
		{[]string{"http", "listeners", "loopback", "address"}, fmt.Sprintf("127.0.0.1:%d", selectivePort)},
		{[]string{"host", "daemon"}, "systemd"},
		{[]string{"host", "mcp-client-name"}, "custom-client"},
		{[]string{"host", "backup-keep"}, 3},
		{[]string{"log", "level"}, "debug"},
		{[]string{"github", "owner"}, "acme"},
		{[]string{"train", "poll-interval"}, "99s"},
	} {
		got := hostLifecycleLookup(t, doc, check.keys...)
		if !reflect.DeepEqual(got, check.want) {
			t.Errorf("selective config %v = %#v, want %#v", check.keys, got, check.want)
		}
	}
	hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(project), "merge-train", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", initialPort))
	hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(project), "custom-client", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", selectivePort))

	forced := env.setup(project, nil, "--force", "--mcp=true")
	hostLifecycleRequireSuccess(t, "forced setup", forced)
	wantForced := hostLifecycleRenderConfig(selectivePort, 5, "systemd", "custom-client")
	if got := string(hostLifecycleReadFile(t, hostLifecycleConfigPath(project))); got != wantForced {
		t.Errorf("forced config = %q, want %q", got, wantForced)
	}
	doc = hostLifecycleParseConfig(t, hostLifecycleConfigPath(project))
	for _, check := range []struct {
		keys []string
		want any
	}{
		{[]string{"host", "backup-keep"}, 5},
		{[]string{"log", "level"}, "info"},
		{[]string{"github", "owner"}, "example"},
		{[]string{"train", "poll-interval"}, "20s"},
	} {
		got := hostLifecycleLookup(t, doc, check.keys...)
		if !reflect.DeepEqual(got, check.want) {
			t.Errorf("forced config %v = %#v, want %#v", check.keys, got, check.want)
		}
	}
	managedSystemd := filepath.Join(env.home, ".config", "systemd", "user", slug+".service")
	managedBefore := hostLifecycleRequireFile(t, managedSystemd)

	forcedPort := hostLifecycleFreePort(t)
	mcpBefore := hostLifecycleFreezeState(t, hostLifecycleMCPPath(project))
	explicit := env.setup(project, nil, "--force", "--port", strconv.Itoa(forcedPort), "--daemon", "none", "--client-name", "forced-client", "--mcp=false")
	hostLifecycleRequireSuccess(t, "explicit force setup", explicit)
	if explicit.stdout != "" {
		t.Errorf("explicit force setup stdout = %q, want empty for --daemon none", explicit.stdout)
	}
	wantExplicit := hostLifecycleRenderConfig(forcedPort, 5, "none", "forced-client")
	if got := string(hostLifecycleReadFile(t, hostLifecycleConfigPath(project))); got != wantExplicit {
		t.Errorf("explicit forced config = %q, want %q", got, wantExplicit)
	}
	hostLifecycleRequireUnchanged(t, hostLifecycleMCPPath(project), mcpBefore)
	managedAfter := hostLifecycleRequireFile(t, managedSystemd)
	if !os.SameFile(managedBefore, managedAfter) || !managedBefore.ModTime().Equal(managedAfter.ModTime()) {
		t.Errorf("systemd managed file changed under --daemon none")
	}
}

// TestHostLifecycleMCPConfig checks MCP registration creation, merge, idempotence, custom keys and invalid JSON preservation.
func TestHostLifecycleMCPConfig(t *testing.T) {
	t.Run("create missing", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("mcp-create")
		port := hostLifecycleFreePort(t)
		result := env.setup(project, nil, "--port", strconv.Itoa(port), "--mcp=true", "--daemon", "none")
		hostLifecycleRequireSuccess(t, "setup", result)
		want := fmt.Sprintf("{\n  \"mcpServers\": {\n    \"merge-train\": {\n      \"type\": \"http\",\n      \"url\": \"http://127.0.0.1:%d/mcp/train\"\n    }\n  }\n}\n", port)
		if got := string(hostLifecycleReadFile(t, hostLifecycleMCPPath(project))); got != want {
			t.Fatalf(".mcp.json = %q, want %q", got, want)
		}
		hostLifecycleRequireMode(t, hostLifecycleMCPPath(project), 0o644)
		hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(project), "merge-train", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port))
		entries, err := os.ReadDir(project)
		if err != nil {
			t.Fatalf("reading project directory: %v", err)
		}
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		sort.Strings(names)
		if wantNames := []string{".git", ".mcp.json", ".merge-train"}; !reflect.DeepEqual(names, wantNames) {
			t.Errorf("project entries = %v, want %v", names, wantNames)
		}
	})

	t.Run("merge preserves unknown keys and servers", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("mcp-merge")
		original := `{
  "custom": {"nested": [1, true, "x"]},
  "mcpServers": {
    "other-server": {"type": "stdio", "command": "other", "args": ["--flag"]},
    "merge-train": {"type": "http", "url": "http://127.0.0.1:1/old"}
  }
}
`
		hostLifecycleWriteFile(t, hostLifecycleMCPPath(project), []byte(original))
		port := hostLifecycleFreePort(t)
		result := env.setup(project, nil, "--port", strconv.Itoa(port), "--mcp=true", "--daemon", "none")
		hostLifecycleRequireSuccess(t, "setup", result)
		top, servers := hostLifecycleMCPServers(t, hostLifecycleMCPPath(project))
		if len(top) != 2 {
			t.Errorf("top-level keys = %v, want custom and mcpServers", top)
		}
		originalTop := hostLifecycleDecodeJSON(t, []byte(original)).(map[string]any)
		if !reflect.DeepEqual(top["custom"], originalTop["custom"]) {
			t.Errorf("custom key = %v, want %v", top["custom"], originalTop["custom"])
		}
		originalServers := originalTop["mcpServers"].(map[string]any)
		if len(servers) != 2 {
			t.Errorf("mcpServers keys = %v, want 2 entries", servers)
		}
		if !reflect.DeepEqual(servers["other-server"], originalServers["other-server"]) {
			t.Errorf("other-server = %v, want %v", servers["other-server"], originalServers["other-server"])
		}
		hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(project), "merge-train", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port))

		mcpState := hostLifecycleFreezeState(t, hostLifecycleMCPPath(project))
		configState := hostLifecycleFreezeState(t, hostLifecycleConfigPath(project))
		repeat := env.setup(project, nil)
		hostLifecycleRequireSuccess(t, "repeat setup", repeat)
		hostLifecycleRequireUnchanged(t, hostLifecycleMCPPath(project), mcpState)
		hostLifecycleRequireUnchanged(t, hostLifecycleConfigPath(project), configState)

		updatedPort := hostLifecycleFreePort(t)
		update := env.setup(project, nil, "--port", strconv.Itoa(updatedPort), "--client-name", "other-client", "--mcp=true")
		hostLifecycleRequireSuccess(t, "custom client setup", update)
		_, servers = hostLifecycleMCPServers(t, hostLifecycleMCPPath(project))
		serversTop := hostLifecycleDecodeJSON(t, hostLifecycleReadFile(t, hostLifecycleMCPPath(project))).(map[string]any)
		if len(serversTop) != 2 {
			t.Errorf("top-level keys after custom client = %v", serversTop)
		}
		if !reflect.DeepEqual(servers["other-server"], originalServers["other-server"]) {
			t.Errorf("other-server after custom client = %v, want %v", servers["other-server"], originalServers["other-server"])
		}
		hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(project), "merge-train", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port))
		hostLifecycleRequireMCPServer(t, hostLifecycleMCPPath(project), "other-client", fmt.Sprintf("http://127.0.0.1:%d/mcp/train", updatedPort))
	})

	t.Run("invalid json unchanged", func(t *testing.T) {
		cases := []struct {
			name    string
			content string
		}{
			{name: "syntax error", content: "{\"mcpServers\": [oops\n"},
			{name: "non-object servers", content: "{\"mcpServers\": []}\n"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				env := newHostLifecycleEnv(t)
				project := env.initProject("mcp-invalid")
				hostLifecycleWriteFile(t, hostLifecycleMCPPath(project), []byte(tc.content))
				mcpState := hostLifecycleFreezeState(t, hostLifecycleMCPPath(project))
				result := env.setup(project, nil, "--daemon", "systemd", "--mcp=true", "--port", strconv.Itoa(hostLifecycleFreePort(t)))
				hostLifecycleRequireFailure(t, "setup with invalid .mcp.json", result, 2, "mcp-config-invalid", hostLifecycleMCPPath(project))
				hostLifecycleRequireUnchanged(t, hostLifecycleMCPPath(project), mcpState)
				hostLifecycleRequireFile(t, hostLifecycleConfigPath(project))
				hostLifecycleRequireFile(t, hostLifecycleStateDBPath(project))
				hostLifecycleRequireFile(t, hostLifecycleFingerprintPath(project))
				hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))
				managed := filepath.Join(env.home, ".config", "systemd", "user", hostLifecycleSlug(project)+".service")
				hostLifecycleRequireMissing(t, managed)
				doc := hostLifecycleParseConfig(t, hostLifecycleConfigPath(project))
				if got := hostLifecycleStringAt(t, doc, "host", "daemon"); got != "systemd" {
					t.Errorf("host.daemon = %q, want systemd persisted before .mcp.json failure", got)
				}
			})
		}
	})

	t.Run("mcp false leaves invalid file alone", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("mcp-disabled")
		hostLifecycleWriteFile(t, hostLifecycleMCPPath(project), []byte("not json at all\n"))
		mcpState := hostLifecycleFreezeState(t, hostLifecycleMCPPath(project))
		result := env.setup(project, nil, "--mcp=false", "--daemon", "none", "--port", strconv.Itoa(hostLifecycleFreePort(t)))
		hostLifecycleRequireSuccess(t, "setup --mcp=false", result)
		hostLifecycleRequireUnchanged(t, hostLifecycleMCPPath(project), mcpState)
		hostLifecycleRequireFile(t, hostLifecycleConfigPath(project))
		hostLifecycleRequireFile(t, hostLifecycleStateDBPath(project))
		hostLifecycleRequireFile(t, hostLifecycleFingerprintPath(project))
	})
}

// TestHostLifecycleMigrateBackupAndFailure checks fingerprint backups, retention, real SQLite content and failure exits.
func TestHostLifecycleMigrateBackupAndFailure(t *testing.T) {
	t.Run("fingerprint backup and same-fingerprint skip", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("migrate-backup")
		setup := env.setup(project, nil, "--port", strconv.Itoa(hostLifecycleFreePort(t)), "--mcp=false", "--daemon", "none")
		hostLifecycleRequireSuccess(t, "setup", setup)
		dbPath := hostLifecycleStateDBPath(project)

		noop := env.runProjectCommand(project, hostLifecycleConfigPath(project), nil, 30*time.Second, "migrate")
		hostLifecycleRequireSuccess(t, "first migrate", noop)
		if backups := hostLifecycleBackupNames(t, project); len(backups) != 0 {
			t.Fatalf("backups on same fingerprint = %v, want none", backups)
		}

		hostLifecycleSQLiteExec(t, dbPath, "CREATE TABLE backup_marker (value TEXT NOT NULL)", "INSERT INTO backup_marker (value) VALUES ('pre-migration')")
		recordsBefore := hostLifecycleSQLiteMigrationRecords(t, dbPath)
		oldFingerprint := "sha256:" + strings.Repeat("0", 64)
		hostLifecycleWriteFile(t, hostLifecycleFingerprintPath(project), []byte(oldFingerprint+"\n"))
		configState := hostLifecycleFreezeState(t, hostLifecycleConfigPath(project))

		result := env.runProjectCommand(project, hostLifecycleConfigPath(project), nil, 30*time.Second, "migrate")
		hostLifecycleRequireSuccess(t, "migrate with changed fingerprint", result)
		backups := hostLifecycleBackupNames(t, project)
		if len(backups) != 1 {
			t.Fatalf("backups = %v, want exactly one", backups)
		}
		if !regexp.MustCompile(`^state-\d{8}T\d{6}Z\.db$`).MatchString(backups[0]) {
			t.Errorf("backup name = %q, want state-<UTC>.db", backups[0])
		}
		backupPath := filepath.Join(hostLifecycleBackupsDir(project), backups[0])
		hostLifecycleRequireMode(t, backupPath, 0o600)
		hostLifecycleRequireSQLiteIntegrity(t, backupPath)
		hostLifecycleRequireTrainTables(t, backupPath)
		if markers := hostLifecycleSQLiteStrings(t, backupPath, "SELECT value FROM backup_marker"); !reflect.DeepEqual(markers, []string{"pre-migration"}) {
			t.Errorf("backup marker rows = %v, want [pre-migration]", markers)
		}
		if records := hostLifecycleSQLiteMigrationRecords(t, backupPath); !reflect.DeepEqual(records, recordsBefore) {
			t.Errorf("backup db_migrations = %v, want %v", records, recordsBefore)
		}

		fingerprint := strings.TrimSpace(string(hostLifecycleReadFile(t, hostLifecycleFingerprintPath(project))))
		if fingerprint == oldFingerprint || !regexp.MustCompile(`^sha256:[0-9a-f]{64}$`).MatchString(fingerprint) {
			t.Errorf("fingerprint after migrate = %q, want new sha256 hex", fingerprint)
		}
		hostLifecycleRequireUnchanged(t, hostLifecycleConfigPath(project), configState)
		hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))

		again := env.runProjectCommand(project, hostLifecycleConfigPath(project), nil, 30*time.Second, "migrate")
		hostLifecycleRequireSuccess(t, "second migrate", again)
		if got := hostLifecycleBackupNames(t, project); !reflect.DeepEqual(got, backups) {
			t.Errorf("backups after second migrate = %v, want unchanged %v", got, backups)
		}
	})

	t.Run("backup retention keeps recent backup-keep", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("migrate-retention")
		globalPath := filepath.Join(env.baseDir, "global.yaml")
		hostLifecycleWriteFile(t, globalPath, []byte("host:\n  backup-keep: 2\n"))
		setup := env.setup(project, []string{"MERGE_TRAIN_GLOBAL_CONFIG=" + globalPath}, "--port", strconv.Itoa(hostLifecycleFreePort(t)), "--mcp=false", "--daemon", "none")
		hostLifecycleRequireSuccess(t, "setup", setup)
		configDoc := hostLifecycleParseConfig(t, hostLifecycleConfigPath(project))
		if got := hostLifecycleIntAt(t, configDoc, "host", "backup-keep"); got != 2 {
			t.Fatalf("host.backup-keep = %d, want 2", got)
		}
		backupsDir := hostLifecycleBackupsDir(project)
		if err := os.MkdirAll(backupsDir, 0o755); err != nil {
			t.Fatalf("creating backups directory: %v", err)
		}
		oldNames := []string{
			"state-20200101T000000Z.db",
			"state-20200102T000000Z.db",
			"state-20200103T000000Z.db",
		}
		for _, name := range oldNames {
			target := filepath.Join(backupsDir, name)
			hostLifecycleSQLiteVacuum(t, hostLifecycleStateDBPath(project), target)
			if err := os.Chmod(target, 0o600); err != nil {
				t.Fatalf("chmod %s: %v", target, err)
			}
		}
		notePath := filepath.Join(backupsDir, "notes.txt")
		hostLifecycleWriteFile(t, notePath, []byte("keep\n"))
		hostLifecycleWriteFile(t, hostLifecycleFingerprintPath(project), []byte("sha256:"+strings.Repeat("b", 64)+"\n"))

		result := env.runProjectCommand(project, hostLifecycleConfigPath(project), nil, 30*time.Second, "migrate")
		hostLifecycleRequireSuccess(t, "migrate retention", result)
		names := hostLifecycleBackupNames(t, project)
		if len(names) != 2 {
			t.Fatalf("backups after prune = %v, want 2", names)
		}
		if names[0] != oldNames[2] {
			t.Errorf("retained older backup = %q, want %q", names[0], oldNames[2])
		}
		if !regexp.MustCompile(`^state-\d{8}T\d{6}Z\.db$`).MatchString(names[1]) || names[1] == oldNames[2] {
			t.Errorf("newest backup = %q, want newly created timestamp name", names[1])
		}
		hostLifecycleRequireSQLiteIntegrity(t, filepath.Join(backupsDir, names[1]))
		hostLifecycleRequireSQLiteIntegrity(t, filepath.Join(backupsDir, oldNames[2]))
		if got := string(hostLifecycleReadFile(t, notePath)); got != "keep\n" {
			t.Errorf("unrelated backup directory file = %q, want keep\n", got)
		}
	})

	t.Run("migration failure names backup and preserves fingerprint", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("migrate-failure")
		port := hostLifecycleFreePort(t)
		configPath := hostLifecycleConfigPath(project)
		hostLifecycleWriteFile(t, configPath, []byte(hostLifecycleRenderConfig(port, 5, "none", "merge-train")))
		configState := hostLifecycleFreezeState(t, configPath)
		dbPath := hostLifecycleStateDBPath(project)
		hostLifecycleSQLiteExec(t, dbPath, "CREATE TABLE targets (id INTEGER PRIMARY KEY)", "INSERT INTO targets (id) VALUES (42)")
		oldFingerprint := "sha256:" + strings.Repeat("a", 64)
		hostLifecycleWriteFile(t, hostLifecycleFingerprintPath(project), []byte(oldFingerprint+"\n"))
		fingerprintState := hostLifecycleFreezeState(t, hostLifecycleFingerprintPath(project))

		result := env.runProjectCommand(project, configPath, nil, 30*time.Second, "migrate")
		hostLifecycleRequireFailure(t, "migrate conflict", result, 1, "migration-failed", "train", "0001_init.sql")
		backups := hostLifecycleBackupNames(t, project)
		if len(backups) != 1 {
			t.Fatalf("backups = %v, want exactly one", backups)
		}
		backupPath := filepath.Join(hostLifecycleBackupsDir(project), backups[0])
		if !strings.Contains(result.stderr, backupPath) {
			t.Errorf("migration-failed stderr = %q, want backup path %q", result.stderr, backupPath)
		}
		hostLifecycleRequireSQLiteIntegrity(t, backupPath)
		if ids := hostLifecycleSQLiteStrings(t, backupPath, "SELECT CAST(id AS TEXT) FROM targets"); !reflect.DeepEqual(ids, []string{"42"}) {
			t.Errorf("backup target rows = %v, want [42]", ids)
		}
		hostLifecycleRequireUnchanged(t, configPath, configState)
		hostLifecycleRequireUnchanged(t, hostLifecycleFingerprintPath(project), fingerprintState)
	})

	t.Run("backup failure leaves database and fingerprint untouched", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("backup-failure")
		port := hostLifecycleFreePort(t)
		configPath := hostLifecycleConfigPath(project)
		hostLifecycleWriteFile(t, configPath, []byte(hostLifecycleRenderConfig(port, 5, "none", "merge-train")))
		configState := hostLifecycleFreezeState(t, configPath)
		dbPath := hostLifecycleStateDBPath(project)
		hostLifecycleWriteFile(t, dbPath, []byte("not a sqlite database\n"))
		dbState := hostLifecycleFreezeState(t, dbPath)

		result := env.runProjectCommand(project, configPath, nil, 30*time.Second, "migrate")
		hostLifecycleRequireFailure(t, "migrate backup failure", result, 1, "backup-failed", dbPath)
		hostLifecycleRequireUnchanged(t, configPath, configState)
		hostLifecycleRequireUnchanged(t, dbPath, dbState)
		hostLifecycleRequireMissing(t, hostLifecycleFingerprintPath(project))
		if backups := hostLifecycleBackupNames(t, project); len(backups) != 0 {
			t.Errorf("backups = %v, want none", backups)
		}
	})
}
