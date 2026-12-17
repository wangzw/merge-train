package host

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	yamlv3 "go.yaml.in/yaml/v3"

	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/merge-train/internal/train"
)

type setupTestRunRequest struct {
	Mode             string          `json:"mode"`
	Setup            setupOptions    `json:"setup"`
	Paths            runtimePaths    `json:"paths"`
	GlobalConfigPath string          `json:"global_config_path"`
	Info             setupSystemInfo `json:"info"`
}

type setupTestRunResult struct {
	Error      string            `json:"error"`
	Identifier string            `json:"identifier"`
	ExitCode   int               `json:"exit_code"`
	Stdout     string            `json:"stdout"`
	Stderr     string            `json:"-"`
	Env        map[string]string `json:"env,omitempty"`
}

type setupTestMigrationRecord struct {
	Module    string
	File      string
	AppliedAt string
}

func TestSetupHelperProcess(t *testing.T) {
	if os.Getenv("MERGE_TRAIN_SETUP_HELPER") != "1" {
		t.Skip("helper process only")
	}
	requestPath := os.Getenv("MERGE_TRAIN_SETUP_REQ")
	resultPath := os.Getenv("MERGE_TRAIN_SETUP_RES")
	data, err := os.ReadFile(requestPath)
	if err != nil {
		t.Fatalf("reading helper request: %v", err)
	}
	var req setupTestRunRequest
	if err := json.Unmarshal(data, &req); err != nil {
		t.Fatalf("decoding helper request: %v", err)
	}
	var stdout bytes.Buffer
	var runErr error
	switch req.Mode {
	case "migrate":
		runErr = runMigrate(context.Background(), req.Paths)
	case "setup":
		runErr = runSetup(context.Background(), req.Setup, req.Paths, req.GlobalConfigPath, req.Info, &stdout)
	case "env":
	case "sleep":
		time.Sleep(2 * time.Second)
	default:
		t.Fatalf("unknown helper mode %q", req.Mode)
	}
	result := setupTestRunResult{Stdout: stdout.String()}
	if req.Mode == "env" {
		result.Env = map[string]string{
			"HOME":                      os.Getenv("HOME"),
			"XDG_CONFIG_HOME":           os.Getenv("XDG_CONFIG_HOME"),
			"MERGE_TRAIN_GLOBAL_CONFIG": os.Getenv("MERGE_TRAIN_GLOBAL_CONFIG"),
			"MERGE_TRAIN_CONFIG":        os.Getenv("MERGE_TRAIN_CONFIG"),
		}
	}
	if runErr != nil {
		result.Error = runErr.Error()
		result.Identifier, result.ExitCode = classifyError(runErr)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("encoding helper result: %v", err)
	}
	if err := os.WriteFile(resultPath, encoded, 0o600); err != nil {
		t.Fatalf("writing helper result: %v", err)
	}
}

var setupTestHelperTimeout = 60 * time.Second

func setupTestRun(t *testing.T, mode, root, configPath string, setup setupOptions, globalPath string, info setupSystemInfo) setupTestRunResult {
	t.Helper()
	dir := t.TempDir()
	requestPath := filepath.Join(dir, "request.json")
	resultPath := filepath.Join(dir, "result.json")
	if configPath == "" {
		configPath = filepath.Join(root, ".merge-train", "config.yaml")
	}
	request := setupTestRunRequest{
		Mode:             mode,
		Setup:            setup,
		Paths:            newRuntimePaths(root, configPath),
		GlobalConfigPath: globalPath,
		Info:             info,
	}
	encoded, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encoding helper request: %v", err)
	}
	if err := os.WriteFile(requestPath, encoded, 0o600); err != nil {
		t.Fatalf("writing helper request: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), setupTestHelperTimeout)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSetupHelperProcess$")
	command.Dir = root
	command.Env = hostTestIsolatedEnv(t, map[string]string{
		"MERGE_TRAIN_SETUP_HELPER": "1",
		"MERGE_TRAIN_SETUP_REQ":    requestPath,
		"MERGE_TRAIN_SETUP_RES":    resultPath,
	})
	var output, stderr bytes.Buffer
	command.Stdout = &output
	command.Stderr = io.MultiWriter(&output, &stderr)
	if err := command.Start(); err != nil {
		t.Fatalf("starting helper process: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	var runErr error
	select {
	case runErr = <-done:
		if ctx.Err() != nil {
			return setupTestRunResult{Error: fmt.Sprintf("setup helper process timed out after %s", setupTestHelperTimeout)}
		}
	case <-ctx.Done():
		if command.Process != nil {
			_ = command.Process.Kill()
		}
		<-done
		return setupTestRunResult{Error: fmt.Sprintf("setup helper process timed out after %s", setupTestHelperTimeout)}
	}
	if runErr != nil {
		t.Fatalf("helper process failed: %v\n%s", runErr, output.String())
	}
	resultData, err := os.ReadFile(resultPath)
	if err != nil {
		t.Fatalf("reading helper result: %v\n%s", err, output.String())
	}
	var result setupTestRunResult
	if err := json.Unmarshal(resultData, &result); err != nil {
		t.Fatalf("decoding helper result: %v\n%s", err, resultData)
	}
	result.Stderr = stderr.String()
	return result
}

// TestSetupHelperProcessIsolatesEnvironment checks setup helper subprocesses ignore inherited user configuration paths.
func TestSetupHelperProcessIsolatesEnvironment(t *testing.T) {
	fakeEnv := hostTestPoisonEnvironment(t)
	root := t.TempDir()
	result := setupTestRun(t, "env", root, "", setupOptions{}, "", setupTestInfo(t))
	if result.Error != "" {
		t.Fatalf("setup env probe error = %s", result.Error)
	}
	for key, fakeValue := range fakeEnv {
		if got := result.Env[key]; got == fakeValue {
			t.Errorf("setup helper %s = %q, want isolated value", key, got)
		} else if key != "MERGE_TRAIN_CONFIG" && got == "" {
			t.Errorf("setup helper %s is empty, want isolated value", key)
		}
	}
}

// TestSetupHelperProcessTimesOut checks setup helper processes are killed and waited on when they exceed the bounded timeout.
func TestSetupHelperProcessTimesOut(t *testing.T) {
	previous := setupTestHelperTimeout
	setupTestHelperTimeout = 100 * time.Millisecond
	t.Cleanup(func() { setupTestHelperTimeout = previous })
	root := t.TempDir()
	started := time.Now()
	result := setupTestRun(t, "sleep", root, "", setupOptions{}, "", setupTestInfo(t))
	elapsed := time.Since(started)
	if !strings.Contains(result.Error, "timed out") {
		t.Fatalf("setup helper result error = %q, want timeout", result.Error)
	}
	if elapsed >= 2*time.Second {
		t.Errorf("setup helper returned after %s, want bounded timeout", elapsed)
	}
}

func setupTestRunSetup(t *testing.T, root string, opts setupOptions, globalPath string, info setupSystemInfo) setupTestRunResult {
	t.Helper()
	return setupTestRun(t, "setup", root, filepath.Join(root, ".merge-train", "config.yaml"), opts, globalPath, info)
}

func setupTestPaths(root string) runtimePaths {
	return newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
}

func setupTestInfo(t *testing.T) setupSystemInfo {
	t.Helper()
	return setupSystemInfo{
		HomeDir:    t.TempDir(),
		GOOS:       "linux",
		Executable: "/opt/merge-train/bin/merge-train",
		UID:        1234,
	}
}

func setupTestMissingGlobal(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "global-config.yaml")
}

func setupTestConfig(t *testing.T, path string) hostCfgTestTemplate {
	t.Helper()
	data := hostCfgTestReadFile(t, path)
	var cfg hostCfgTestTemplate
	if err := yamlv3.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("parsing configuration %s: %v", path, err)
	}
	return cfg
}

func setupTestConfigPort(t *testing.T, cfg hostCfgTestTemplate) int {
	t.Helper()
	address := cfg.HTTP.Listeners["loopback"].Address
	_, portText, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatalf("splitting listen address %q: %v", address, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parsing listen port %q: %v", portText, err)
	}
	return port
}

func setupTestDatabase(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	locator := url.URL{Scheme: "file", Path: dbPath}
	db, err := sql.Open("speed-db-sqlite", locator.String()+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("opening database %s: %v", dbPath, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func setupTestTables(t *testing.T, dbPath string) []string {
	t.Helper()
	db := setupTestDatabase(t, dbPath)
	rows, err := db.Query(`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	if err != nil {
		t.Fatalf("listing tables of %s: %v", dbPath, err)
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scanning table name: %v", err)
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading table names: %v", err)
	}
	return tables
}

func setupTestMigrationRecords(t *testing.T, dbPath string) []setupTestMigrationRecord {
	t.Helper()
	db := setupTestDatabase(t, dbPath)
	rows, err := db.Query(`SELECT module, file, COALESCE(CAST(applied_at AS TEXT), '') FROM db_migrations ORDER BY module, file`)
	if err != nil {
		t.Fatalf("reading migration records of %s: %v", dbPath, err)
	}
	defer rows.Close()
	var records []setupTestMigrationRecord
	for rows.Next() {
		var record setupTestMigrationRecord
		if err := rows.Scan(&record.Module, &record.File, &record.AppliedAt); err != nil {
			t.Fatalf("scanning migration record: %v", err)
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading migration records: %v", err)
	}
	return records
}

func setupTestBackupNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		t.Fatalf("listing backups in %s: %v", dir, err)
	}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "state-") && strings.HasSuffix(name, ".db") {
			names = append(names, name)
		}
	}
	return names
}

func setupTestRequireTrainTables(t *testing.T, dbPath string) {
	t.Helper()
	tables := setupTestTables(t, dbPath)
	want := []string{"actions", "check_runs", "events", "failures", "runs", "segments", "targets"}
	for _, table := range want {
		found := false
		for _, got := range tables {
			if got == table {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("database %s tables = %v, missing %q", dbPath, tables, table)
		}
	}
}

func setupTestMCPEntry(t *testing.T, path string) mcpServerEntry {
	t.Helper()
	data := hostCfgTestReadFile(t, path)
	if len(data) == 0 || data[len(data)-1] != '\n' {
		t.Fatalf("%s does not end with a newline", path)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	var servers map[string]mcpServerEntry
	if err := json.Unmarshal(top["mcpServers"], &servers); err != nil {
		t.Fatalf("parsing mcpServers in %s: %v", path, err)
	}
	return servers["merge-train"]
}

func setupTestMCPEntryForClient(t *testing.T, path, client string) (mcpServerEntry, bool) {
	t.Helper()
	data := hostCfgTestReadFile(t, path)
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	var servers map[string]mcpServerEntry
	if err := json.Unmarshal(top["mcpServers"], &servers); err != nil {
		t.Fatalf("parsing mcpServers in %s: %v", path, err)
	}
	entry, ok := servers[client]
	return entry, ok
}

func setupTestDirectorySnapshot(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("listing directory %s: %v", dir, err)
	}
	snapshot := make(map[string]string, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			snapshot[name] = "<dir>"
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("reading %s: %v", filepath.Join(dir, name), err)
		}
		snapshot[name] = string(data)
	}
	return snapshot
}

func setupTestRequireFile(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if info.IsDir() {
		t.Fatalf("%s is a directory", path)
	}
}

func setupTestRequireDir(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", path)
	}
}

func setupTestRequireMissing(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat %s error = %v, want not exist", path, err)
	}
}

func setupTestExpectedFingerprint(t *testing.T) string {
	t.Helper()
	registry := core.New()
	registry.Register(train.Module())
	fingerprint, err := computeFingerprint(registry)
	if err != nil {
		t.Fatalf("computeFingerprint: %v", err)
	}
	return fingerprint
}

func setupTestRequireFailure(t *testing.T, result setupTestRunResult, identifier string, exitCode int) {
	t.Helper()
	if result.Error == "" {
		t.Fatal("expected error, got success")
	}
	if result.Identifier != identifier || result.ExitCode != exitCode {
		t.Fatalf("classified error = %q/%d, want %q/%d (error: %s)", result.Identifier, result.ExitCode, identifier, exitCode, result.Error)
	}
}

// TestSetupNewProjectCreatesLayoutConfigDatabaseFingerprintAndMCP checks a fresh setup builds the full project state.
func TestSetupNewProjectCreatesLayoutConfigDatabaseFingerprintAndMCP(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	info := setupTestInfo(t)
	result := setupTestRunSetup(t, root, setupOptions{MCP: true}, setupTestMissingGlobal(t), info)
	if result.Error != "" {
		t.Fatalf("setup error = %s", result.Error)
	}

	for _, dir := range []string{paths.Dir, paths.Logs, paths.Backups, paths.Tmp, paths.Worktrees} {
		setupTestRequireDir(t, dir)
	}
	for _, file := range []string{paths.Config, paths.Database, paths.Fingerprint, paths.Lock, paths.MCP} {
		setupTestRequireFile(t, file)
	}
	setupTestRequireMissing(t, paths.Runtime)
	if got := string(hostCfgTestReadFile(t, filepath.Join(paths.Dir, ".gitignore"))); got != "*\n!.gitignore\n" {
		t.Errorf(".gitignore = %q, want %q", got, "*\n!.gitignore\n")
	}
	if backups := setupTestBackupNames(t, paths.Backups); len(backups) != 0 {
		t.Errorf("backups = %v, want none", backups)
	}

	cfg := setupTestConfig(t, paths.Config)
	port := setupTestConfigPort(t, cfg)
	configData := hostCfgTestReadFile(t, paths.Config)
	if want := renderProjectConfig(port, 5, "none", "merge-train"); !bytes.Equal(configData, want) {
		t.Errorf("config = %q, want template %q", configData, want)
	}

	fingerprint, exists, err := readFingerprint(paths.Fingerprint)
	if err != nil {
		t.Fatalf("readFingerprint: %v", err)
	}
	if !exists || !regexp.MustCompile(`^sha256:[0-9a-f]{64}$`).MatchString(fingerprint) {
		t.Fatalf("fingerprint = %q (exists %v), want sha256 hex", fingerprint, exists)
	}
	expectedFingerprint := setupTestExpectedFingerprint(t)
	if fingerprint != expectedFingerprint {
		t.Errorf("fingerprint = %q, want %q", fingerprint, expectedFingerprint)
	}
	if got := string(hostCfgTestReadFile(t, paths.Fingerprint)); got != expectedFingerprint+"\n" {
		t.Errorf("fingerprint file = %q, want single line with newline", got)
	}

	setupTestRequireTrainTables(t, paths.Database)
	records := setupTestMigrationRecords(t, paths.Database)
	applied := make(map[string]bool)
	for _, record := range records {
		if record.Module == "train" {
			applied[record.File] = true
		}
	}
	for _, file := range []string{"0001_init.sql", "0002_check_runs_segment.sql", "0003_targets_cleaned_event_id.sql"} {
		if !applied[file] {
			t.Errorf("db_migrations = %+v, missing train file %q", records, file)
		}
	}

	entry := setupTestMCPEntry(t, paths.MCP)
	wantEntry := mcpServerEntry{Type: "http", URL: fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port)}
	if entry != wantEntry {
		t.Errorf(".mcp.json entry = %+v, want %+v", entry, wantEntry)
	}
}

// TestSetupReportsDSNValueFromPrimaryConfig checks setup names the primary config source for a configured db.sqlite.dsn.
func TestSetupReportsDSNValueFromPrimaryConfig(t *testing.T) {
	root := t.TempDir()
	result := setupTestRunSetup(t, root, setupOptions{MCP: true}, setupTestMissingGlobal(t), setupTestInfo(t))
	if result.Error != "" {
		t.Fatalf("setup error = %s", result.Error)
	}
	want := `sensitive item "db.sqlite.dsn" takes its value from the primary config source`
	found := false
	for _, line := range strings.Split(result.Stderr, "\n") {
		if !strings.Contains(line, `"db.sqlite.dsn"`) {
			continue
		}
		found = true
		if !strings.Contains(line, want) {
			t.Errorf("db.sqlite.dsn diagnostic = %q, want %q", line, want)
		}
	}
	if !found {
		t.Fatalf("setup stderr lacks a db.sqlite.dsn diagnostic:\n%s", result.Stderr)
	}
}

// TestSetupRepeatRunIsIdempotent checks a second setup leaves config, MCP registration, backups and migrations unchanged.
func TestSetupRepeatRunIsIdempotent(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	info := setupTestInfo(t)
	global := setupTestMissingGlobal(t)
	opts := setupOptions{MCP: true}
	if result := setupTestRunSetup(t, root, opts, global, info); result.Error != "" {
		t.Fatalf("first setup error = %s", result.Error)
	}
	configInfoBefore, err := os.Stat(paths.Config)
	if err != nil {
		t.Fatalf("stat config: %v", err)
	}
	mcpInfoBefore, err := os.Stat(paths.MCP)
	if err != nil {
		t.Fatalf("stat .mcp.json: %v", err)
	}
	configBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.Config)...)
	mcpBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.MCP)...)
	recordsBefore := setupTestMigrationRecords(t, paths.Database)
	fingerprintBefore, _, err := readFingerprint(paths.Fingerprint)
	if err != nil {
		t.Fatalf("readFingerprint before: %v", err)
	}
	time.Sleep(20 * time.Millisecond)

	if result := setupTestRunSetup(t, root, opts, global, info); result.Error != "" {
		t.Fatalf("second setup error = %s", result.Error)
	}
	configAfter := hostCfgTestReadFile(t, paths.Config)
	if !bytes.Equal(configBefore, configAfter) {
		t.Errorf("config changed on repeat setup:\nbefore: %s\nafter: %s", configBefore, configAfter)
	}
	mcpAfter := hostCfgTestReadFile(t, paths.MCP)
	if !bytes.Equal(mcpBefore, mcpAfter) {
		t.Errorf(".mcp.json changed on repeat setup:\nbefore: %s\nafter: %s", mcpBefore, mcpAfter)
	}
	configInfoAfter, err := os.Stat(paths.Config)
	if err != nil {
		t.Fatalf("stat config after: %v", err)
	}
	mcpInfoAfter, err := os.Stat(paths.MCP)
	if err != nil {
		t.Fatalf("stat .mcp.json after: %v", err)
	}
	if !os.SameFile(configInfoBefore, configInfoAfter) || !configInfoBefore.ModTime().Equal(configInfoAfter.ModTime()) {
		t.Errorf("config was rewritten on repeat setup")
	}
	if !os.SameFile(mcpInfoBefore, mcpInfoAfter) || !mcpInfoBefore.ModTime().Equal(mcpInfoAfter.ModTime()) {
		t.Errorf(".mcp.json was rewritten on repeat setup")
	}
	if backups := setupTestBackupNames(t, paths.Backups); len(backups) != 0 {
		t.Errorf("backups after repeat setup = %v, want none", backups)
	}
	recordsAfter := setupTestMigrationRecords(t, paths.Database)
	if !reflect.DeepEqual(recordsBefore, recordsAfter) {
		t.Errorf("migration records changed on repeat setup:\nbefore: %+v\nafter: %+v", recordsBefore, recordsAfter)
	}
	fingerprintAfter, _, err := readFingerprint(paths.Fingerprint)
	if err != nil {
		t.Fatalf("readFingerprint after: %v", err)
	}
	if fingerprintAfter != fingerprintBefore {
		t.Errorf("fingerprint = %q, want %q", fingerprintAfter, fingerprintBefore)
	}
}

// TestSetupSelectiveFlagsAndForceUpdateKeys checks selective flags preserve other keys while force rewrites the template.
func TestSetupSelectiveFlagsAndForceUpdateKeys(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	info := setupTestInfo(t)
	global := setupTestMissingGlobal(t)
	if result := setupTestRunSetup(t, root, setupOptions{MCP: true}, global, info); result.Error != "" {
		t.Fatalf("initial setup error = %s", result.Error)
	}
	initialConfig := setupTestConfig(t, paths.Config)
	initialPort := setupTestConfigPort(t, initialConfig)

	edited := string(hostCfgTestReadFile(t, paths.Config))
	edited = hostValidateTestSetLine(t, edited, "owner", "acme")
	edited = hostValidateTestSetLine(t, edited, "level", "debug")
	edited = hostValidateTestSetLine(t, edited, "poll-interval", "99s")
	if err := os.WriteFile(paths.Config, []byte(edited), 0o644); err != nil {
		t.Fatalf("editing config: %v", err)
	}

	port := hostCfgTestFreePort(t)
	daemon := "systemd"
	client := "custom-client"
	if result := setupTestRunSetup(t, root, setupOptions{
		Port:       &port,
		Daemon:     &daemon,
		ClientName: &client,
		MCP:        true,
	}, global, info); result.Error != "" {
		t.Fatalf("selective setup error = %s", result.Error)
	}
	cfg := setupTestConfig(t, paths.Config)
	if cfg.HTTP.Listeners["loopback"].Address != fmt.Sprintf("127.0.0.1:%d", port) {
		t.Errorf("address = %q, want port %d", cfg.HTTP.Listeners["loopback"].Address, port)
	}
	if cfg.Host.Daemon != daemon {
		t.Errorf("host.daemon = %q, want %q", cfg.Host.Daemon, daemon)
	}
	if cfg.Host.MCPClientName != client {
		t.Errorf("host.mcp-client-name = %q, want %q", cfg.Host.MCPClientName, client)
	}
	if cfg.GitHub.Owner != "acme" || cfg.Log.Level != "debug" || cfg.Train.PollInterval != "99s" {
		t.Errorf("selective update did not preserve other keys: owner=%q level=%q poll=%q", cfg.GitHub.Owner, cfg.Log.Level, cfg.Train.PollInterval)
	}
	if entry, ok := setupTestMCPEntryForClient(t, paths.MCP, client); !ok || entry.URL != fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port) {
		t.Errorf("custom MCP entry = %+v (present %v)", entry, ok)
	}
	if entry, ok := setupTestMCPEntryForClient(t, paths.MCP, "merge-train"); !ok || entry.URL != fmt.Sprintf("http://127.0.0.1:%d/mcp/train", initialPort) {
		t.Errorf("existing MCP entry = %+v (present %v), want preserved URL on port %d", entry, ok, initialPort)
	}

	if result := setupTestRunSetup(t, root, setupOptions{Force: true, MCP: true}, global, info); result.Error != "" {
		t.Fatalf("force setup error = %s", result.Error)
	}
	if want := renderProjectConfig(port, 5, daemon, client); !bytes.Equal(hostCfgTestReadFile(t, paths.Config), want) {
		t.Errorf("force config = %q, want template %q", hostCfgTestReadFile(t, paths.Config), want)
	}

	forcePort := hostCfgTestFreePort(t)
	forceDaemon := "none"
	forceClient := "forced-client"
	if result := setupTestRunSetup(t, root, setupOptions{
		Port:       &forcePort,
		Daemon:     &forceDaemon,
		ClientName: &forceClient,
		Force:      true,
		MCP:        true,
	}, global, info); result.Error != "" {
		t.Fatalf("explicit force setup error = %s", result.Error)
	}
	if want := renderProjectConfig(forcePort, 5, forceDaemon, forceClient); !bytes.Equal(hostCfgTestReadFile(t, paths.Config), want) {
		t.Errorf("explicit force config = %q, want template %q", hostCfgTestReadFile(t, paths.Config), want)
	}
	if entry, ok := setupTestMCPEntryForClient(t, paths.MCP, forceClient); !ok || entry.URL != fmt.Sprintf("http://127.0.0.1:%d/mcp/train", forcePort) {
		t.Errorf("forced MCP entry = %+v (present %v)", entry, ok)
	}
}

// TestSetupDerivesGitHubRepositoryFromOriginRemote checks setup writes github.owner and github.repo from a GitHub origin remote and falls back to placeholders.
func TestSetupDerivesGitHubRepositoryFromOriginRemote(t *testing.T) {
	cases := []struct {
		name       string
		configFile string
		origin     string
		owner      string
		repo       string
		forbidden  string
	}{
		{"yaml https credentials", "", "https://user:secret-token@github.com/Acme/Widget.git", "Acme", "Widget", "secret-token"},
		{"json ssh with port", "config.json", "ssh://git@github.com:2222/Other-Org/Repo.Name.git", "Other-Org", "Repo.Name", ""},
		{"yaml scp-like", "", "git@github.com:ScpOrg/ScpRepo.git", "ScpOrg", "ScpRepo", ""},
		{"yaml no origin", "", "", "example", "project", ""},
		{"json non github origin", "config.json", "https://gitlab.com/acme/widget.git", "example", "project", ""},
		{"yaml invalid github path", "", "https://github.com/acme/widget/extra", "example", "project", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := projectTestRepo(t)
			if c.origin != "" {
				projectTestGit(t, root, "remote", "add", "origin", c.origin)
			}
			configPath := ""
			if c.configFile != "" {
				configPath = filepath.Join(root, ".merge-train", c.configFile)
			}
			result := setupTestRun(t, "setup", root, configPath, setupOptions{MCP: false}, setupTestMissingGlobal(t), setupTestInfo(t))
			if result.Error != "" || result.Identifier != "" || result.ExitCode != 0 {
				t.Fatalf("setup result = %+v, want success", result)
			}
			if result.Stdout != "" {
				t.Errorf("setup stdout = %q, want empty", result.Stdout)
			}
			resolvedPath := filepath.Join(root, ".merge-train", "config.yaml")
			if configPath != "" {
				resolvedPath = configPath
			}
			data := hostCfgTestReadFile(t, resolvedPath)
			var document map[string]any
			if c.configFile == "config.json" {
				document = hostCfgTestParseJSONConfig(t, resolvedPath)
			} else {
				document = hostCfgTestYAMLDocument(t, data)
			}
			github := hostCfgTestConfigMap(t, document, "github")
			if github["owner"] != c.owner || github["repo"] != c.repo {
				t.Errorf("github identity = %v/%v, want %s/%s", github["owner"], github["repo"], c.owner, c.repo)
			}
			if github["base-url"] != "https://api.github.com" {
				t.Errorf("github.base-url = %v, want https://api.github.com", github["base-url"])
			}
			if c.forbidden != "" && strings.Contains(string(data), c.forbidden) {
				t.Errorf("setup config leaked %q: %s", c.forbidden, data)
			}
		})
	}
}

// TestSetupForceDerivesGitHubRepositoryAndPreservesExistingSettings checks existing config stays byte-identical without --force and --force derives identity while preserving selected settings.
func TestSetupForceDerivesGitHubRepositoryAndPreservesExistingSettings(t *testing.T) {
	root := hostCfgTestGitRepoWithOrigin(t, "https://github.com/ForceOrg/ForceRepo.git")
	paths := setupTestPaths(root)
	port := hostCfgTestFreePort(t)
	existing := []byte("# keep this comment\n" + strings.Replace(string(renderProjectConfig(port, 5, "none", "merge-train")), "poll-interval: 20s", "poll-interval: 7s", 1))
	hostCfgTestWriteFile(t, paths.Config, existing)
	info := setupTestInfo(t)
	global := setupTestMissingGlobal(t)

	result := setupTestRunSetup(t, root, setupOptions{MCP: false}, global, info)
	if result.Error != "" {
		t.Fatalf("setup existing config error = %s", result.Error)
	}
	if got := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(got, existing) {
		t.Errorf("existing config changed without --force:\n%s", got)
	}
	github := hostCfgTestConfigMap(t, hostCfgTestYAMLDocument(t, existing), "github")
	if github["owner"] != "example" || github["repo"] != "project" {
		t.Errorf("existing github identity = %v/%v, want placeholders", github["owner"], github["repo"])
	}

	result = setupTestRunSetup(t, root, setupOptions{Force: true, MCP: false}, global, info)
	if result.Error != "" {
		t.Fatalf("setup --force error = %s", result.Error)
	}
	want := renderProjectConfigWithGitHub(port, 5, "none", "merge-train", githubRepository{Owner: "ForceOrg", Repo: "ForceRepo"})
	if got := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(got, want) {
		t.Errorf("forced config = %q, want %q", got, want)
	}
}

// TestSetupMCPFalseSkipsMCPConfigFileAndValidation checks --mcp=false ignores an invalid .mcp.json without touching it.
func TestSetupMCPFalseSkipsMCPConfigFileAndValidation(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	info := setupTestInfo(t)
	existing := []byte("this is not json\n")
	if err := os.WriteFile(paths.MCP, existing, 0o644); err != nil {
		t.Fatalf("writing .mcp.json: %v", err)
	}
	result := setupTestRunSetup(t, root, setupOptions{MCP: false}, setupTestMissingGlobal(t), info)
	if result.Error != "" {
		t.Fatalf("setup with --mcp=false error = %s", result.Error)
	}
	if got := hostCfgTestReadFile(t, paths.MCP); !bytes.Equal(got, existing) {
		t.Errorf(".mcp.json = %q, want unchanged %q", got, existing)
	}
	setupTestRequireFile(t, paths.Config)
	setupTestRequireFile(t, paths.Database)
	setupTestRequireFile(t, paths.Fingerprint)
	setupTestRequireTrainTables(t, paths.Database)
}

// TestSetupDaemonWritesManagedConfigAndPrintsCommands checks systemd, launchd and auto generate managed files and commands.
func TestSetupDaemonWritesManagedConfigAndPrintsCommands(t *testing.T) {
	t.Run("systemd", func(t *testing.T) {
		t.Setenv("MERGE_TRAIN_GITHUB_TOKEN", "setup-token-value")
		root := t.TempDir()
		paths := setupTestPaths(root)
		info := setupTestInfo(t)
		info.UID = 1234
		daemon := "systemd"
		result := setupTestRunSetup(t, root, setupOptions{Daemon: &daemon, MCP: true}, setupTestMissingGlobal(t), info)
		if result.Error != "" {
			t.Fatalf("setup error = %s", result.Error)
		}
		unit := managedSlug(root) + ".service"
		managedPath := filepath.Join(info.HomeDir, ".config", "systemd", "user", unit)
		entry, err := os.Stat(managedPath)
		if err != nil {
			t.Fatalf("stat managed file: %v", err)
		}
		if entry.Mode().Perm() != 0o644 {
			t.Errorf("managed file mode = %o, want 0644", entry.Mode().Perm())
		}
		content := string(hostCfgTestReadFile(t, managedPath))
		for _, fragment := range []string{
			"WorkingDirectory=" + root,
			"ExecStart=" + info.Executable,
			"--project " + root,
			"--config " + paths.Config,
			"serve",
			"Environment=GOTRACEBACK=crash",
			"EnvironmentFile=-" + filepath.Join(info.HomeDir, ".config", "merge-train", "github.env"),
			"StandardOutput=append:" + filepath.Join(paths.Logs, "daemon.out.log"),
			"StandardError=append:" + filepath.Join(paths.Logs, "daemon.err.log"),
			"Restart=on-failure",
			"RestartPreventExitStatus=2",
			"LimitCORE=0",
			"WantedBy=default.target",
		} {
			if !strings.Contains(content, fragment) {
				t.Errorf("systemd unit missing %q:\n%s", fragment, content)
			}
		}
		for _, forbidden := range []string{"MERGE_TRAIN_GITHUB_TOKEN", "setup-token-value"} {
			if strings.Contains(content, forbidden) {
				t.Errorf("systemd unit contains %q:\n%s", forbidden, content)
			}
		}
		envFile := filepath.Join(info.HomeDir, ".config", "merge-train", "github.env")
		if _, err := os.Stat(envFile); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("stat %s error = %v, want ErrNotExist", envFile, err)
		}
		cfg := setupTestConfig(t, paths.Config)
		if cfg.Host.Daemon != daemon {
			t.Errorf("host.daemon = %q, want %q", cfg.Host.Daemon, daemon)
		}
		load := "systemctl --user enable --now " + unit
		unload := "systemctl --user disable --now " + unit
		for _, command := range []string{"systemctl --user daemon-reload", load, unload} {
			if !strings.Contains(result.Stdout, command) {
				t.Errorf("stdout = %q, missing command %q", result.Stdout, command)
			}
		}
		if strings.Index(result.Stdout, load) > strings.Index(result.Stdout, unload) {
			t.Errorf("stdout prints unload before load:\n%s", result.Stdout)
		}
	})

	t.Run("systemd special home path", func(t *testing.T) {
		t.Setenv("MERGE_TRAIN_GITHUB_TOKEN", "special-token-value")
		base := t.TempDir()
		root := t.TempDir()
		info := setupTestInfo(t)
		info.HomeDir = filepath.Join(base, `home dir %p$q "q" 's' \b`)
		daemon := "systemd"
		result := setupTestRunSetup(t, root, setupOptions{Daemon: &daemon, MCP: false}, setupTestMissingGlobal(t), info)
		if result.Error != "" {
			t.Fatalf("setup error = %s", result.Error)
		}
		managedPath := filepath.Join(info.HomeDir, ".config", "systemd", "user", managedSlug(root)+".service")
		content := strings.ReplaceAll(string(hostCfgTestReadFile(t, managedPath)), base, "<BASE>")
		want := `EnvironmentFile=-<BASE>/home dir %%p$q "q" 's' \b/.config/merge-train/github.env` + "\n"
		if !strings.Contains(content, want) {
			t.Errorf("systemd unit missing %q:\n%s", want, content)
		}
		for _, forbidden := range []string{"MERGE_TRAIN_GITHUB_TOKEN", "special-token-value"} {
			if strings.Contains(content, forbidden) {
				t.Errorf("systemd unit contains %q:\n%s", forbidden, content)
			}
		}
		for _, missing := range []string{
			filepath.Join(info.HomeDir, ".config", "merge-train"),
			filepath.Join(info.HomeDir, ".config", "merge-train", "github.env"),
		} {
			if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%s stat error = %v, want ErrNotExist", missing, err)
			}
		}
	})

	t.Run("systemd keeps existing env file", func(t *testing.T) {
		root := t.TempDir()
		info := setupTestInfo(t)
		envDir := filepath.Join(info.HomeDir, ".config", "merge-train")
		if err := os.MkdirAll(envDir, 0o755); err != nil {
			t.Fatalf("mkdir env dir: %v", err)
		}
		envFile := filepath.Join(envDir, "github.env")
		envContent := []byte("MERGE_TRAIN_GITHUB_TOKEN=existing-secret\n")
		if err := os.WriteFile(envFile, envContent, 0o600); err != nil {
			t.Fatalf("write env file: %v", err)
		}
		daemon := "systemd"
		result := setupTestRunSetup(t, root, setupOptions{Daemon: &daemon, MCP: false}, setupTestMissingGlobal(t), info)
		if result.Error != "" {
			t.Fatalf("setup error = %s", result.Error)
		}
		got := hostCfgTestReadFile(t, envFile)
		if !bytes.Equal(got, envContent) {
			t.Errorf("github.env = %q, want unchanged %q", got, envContent)
		}
		entry, err := os.Stat(envFile)
		if err != nil {
			t.Fatalf("stat env file: %v", err)
		}
		if entry.Mode().Perm() != 0o600 {
			t.Errorf("github.env mode = %o, want 0600", entry.Mode().Perm())
		}
		managedPath := filepath.Join(info.HomeDir, ".config", "systemd", "user", managedSlug(root)+".service")
		content := string(hostCfgTestReadFile(t, managedPath))
		if strings.Contains(content, "existing-secret") {
			t.Errorf("systemd unit contains env file content:\n%s", content)
		}
	})

	t.Run("launchd", func(t *testing.T) {
		root := t.TempDir()
		paths := setupTestPaths(root)
		info := setupTestInfo(t)
		info.UID = 2345
		globalPath := filepath.Join(t.TempDir(), "global.yaml")
		if err := os.WriteFile(globalPath, []byte("host:\n  daemon-label-prefix: dev.example\n"), 0o644); err != nil {
			t.Fatalf("writing global config: %v", err)
		}
		daemon := "launchd"
		result := setupTestRunSetup(t, root, setupOptions{Daemon: &daemon, MCP: true}, globalPath, info)
		if result.Error != "" {
			t.Fatalf("setup error = %s", result.Error)
		}
		label := "dev.example." + managedSlug(root)
		managedPath := filepath.Join(info.HomeDir, "Library", "LaunchAgents", label+".plist")
		entry, err := os.Stat(managedPath)
		if err != nil {
			t.Fatalf("stat managed file: %v", err)
		}
		if entry.Mode().Perm() != 0o644 {
			t.Errorf("managed file mode = %o, want 0644", entry.Mode().Perm())
		}
		content := string(hostCfgTestReadFile(t, managedPath))
		for _, fragment := range []string{
			"<string>" + label + "</string>",
			"<string>" + info.Executable + "</string>",
			"<string>" + root + "</string>",
			"<string>" + paths.Config + "</string>",
			"<string>" + filepath.Join(paths.Logs, "daemon.out.log") + "</string>",
			"<string>" + filepath.Join(paths.Logs, "daemon.err.log") + "</string>",
			"<key>RunAtLoad</key>",
			"<key>SuccessfulExit</key>",
		} {
			if !strings.Contains(content, fragment) {
				t.Errorf("launchd plist missing %q:\n%s", fragment, content)
			}
		}
		cfg := setupTestConfig(t, paths.Config)
		if cfg.Host.Daemon != daemon {
			t.Errorf("host.daemon = %q, want %q", cfg.Host.Daemon, daemon)
		}
		load := fmt.Sprintf("launchctl bootstrap gui/%d %s", info.UID, managedQuoteCommandArg(managedPath))
		unload := fmt.Sprintf("launchctl bootout gui/%d %s", info.UID, managedQuoteCommandArg(managedPath))
		if !strings.Contains(result.Stdout, load) || !strings.Contains(result.Stdout, unload) {
			t.Errorf("stdout = %q, want load %q and unload %q", result.Stdout, load, unload)
		}
		if strings.Index(result.Stdout, load) > strings.Index(result.Stdout, unload) {
			t.Errorf("stdout prints unload before load:\n%s", result.Stdout)
		}
	})

	t.Run("auto-linux", func(t *testing.T) {
		root := t.TempDir()
		paths := setupTestPaths(root)
		info := setupTestInfo(t)
		info.GOOS = "linux"
		daemon := "auto"
		result := setupTestRunSetup(t, root, setupOptions{Daemon: &daemon, MCP: false}, setupTestMissingGlobal(t), info)
		if result.Error != "" {
			t.Fatalf("setup error = %s", result.Error)
		}
		cfg := setupTestConfig(t, paths.Config)
		if cfg.Host.Daemon != "auto" {
			t.Errorf("host.daemon = %q, want auto", cfg.Host.Daemon)
		}
		unit := managedSlug(root) + ".service"
		setupTestRequireFile(t, filepath.Join(info.HomeDir, ".config", "systemd", "user", unit))
		setupTestRequireMissing(t, paths.MCP)
		if !strings.Contains(result.Stdout, "systemctl --user enable --now "+unit) {
			t.Errorf("stdout = %q, missing systemd enable command", result.Stdout)
		}
	})

	t.Run("none preserves existing managed file", func(t *testing.T) {
		root := t.TempDir()
		paths := setupTestPaths(root)
		info := setupTestInfo(t)
		global := setupTestMissingGlobal(t)
		daemon := "systemd"
		if result := setupTestRunSetup(t, root, setupOptions{Daemon: &daemon, MCP: false}, global, info); result.Error != "" {
			t.Fatalf("systemd setup error = %s", result.Error)
		}
		managedPath := filepath.Join(info.HomeDir, ".config", "systemd", "user", managedSlug(root)+".service")
		before := append([]byte(nil), hostCfgTestReadFile(t, managedPath)...)
		none := "none"
		result := setupTestRunSetup(t, root, setupOptions{Daemon: &none, MCP: false}, global, info)
		if result.Error != "" {
			t.Fatalf("none setup error = %s", result.Error)
		}
		cfg := setupTestConfig(t, paths.Config)
		if cfg.Host.Daemon != "none" {
			t.Errorf("host.daemon = %q, want none", cfg.Host.Daemon)
		}
		if got := hostCfgTestReadFile(t, managedPath); !bytes.Equal(got, before) {
			t.Errorf("managed file changed under --daemon none")
		}
		if strings.Contains(result.Stdout, "systemctl") {
			t.Errorf("stdout = %q, want no managed commands for none", result.Stdout)
		}
	})
}

// TestSetupPortErrorsLeaveConfigUnwritten checks port-in-use and port-exhausted fail before writing project config.
func TestSetupPortErrorsLeaveConfigUnwritten(t *testing.T) {
	t.Run("port-in-use existing config", func(t *testing.T) {
		root := t.TempDir()
		paths := setupTestPaths(root)
		info := setupTestInfo(t)
		global := setupTestMissingGlobal(t)
		if result := setupTestRunSetup(t, root, setupOptions{MCP: false}, global, info); result.Error != "" {
			t.Fatalf("initial setup error = %s", result.Error)
		}
		configBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.Config)...)
		occupied, _ := hostCfgTestOccupiedPort(t)
		result := setupTestRunSetup(t, root, setupOptions{Port: &occupied, MCP: false}, global, info)
		setupTestRequireFailure(t, result, "port-in-use", 1)
		if got := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(got, configBefore) {
			t.Errorf("config changed after port-in-use:\nbefore: %s\nafter: %s", configBefore, got)
		}
	})

	t.Run("port-in-use new project", func(t *testing.T) {
		root := t.TempDir()
		paths := setupTestPaths(root)
		info := setupTestInfo(t)
		occupied, _ := hostCfgTestOccupiedPort(t)
		result := setupTestRunSetup(t, root, setupOptions{Port: &occupied, MCP: true}, setupTestMissingGlobal(t), info)
		setupTestRequireFailure(t, result, "port-in-use", 1)
		setupTestRequireMissing(t, paths.Config)
		setupTestRequireMissing(t, paths.MCP)
	})

	t.Run("port-exhausted", func(t *testing.T) {
		root := t.TempDir()
		paths := setupTestPaths(root)
		info := setupTestInfo(t)
		occupied, _ := hostCfgTestOccupiedPort(t)
		globalPath := filepath.Join(t.TempDir(), "global.yaml")
		body := fmt.Sprintf("host:\n  port-range: \"%d-%d\"\n", occupied, occupied)
		if err := os.WriteFile(globalPath, []byte(body), 0o644); err != nil {
			t.Fatalf("writing global config: %v", err)
		}
		result := setupTestRunSetup(t, root, setupOptions{MCP: true}, globalPath, info)
		setupTestRequireFailure(t, result, "port-exhausted", 2)
		setupTestRequireMissing(t, paths.Config)
		setupTestRequireMissing(t, paths.MCP)
		setupTestRequireDir(t, paths.Dir)
	})
}

// TestSetupLockHeldPrecedesConfigValidationAndLeavesFilesUnchanged checks a held lock fails before invalid config is read.
func TestSetupLockHeldPrecedesConfigValidationAndLeavesFilesUnchanged(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	if err := os.WriteFile(paths.Config, []byte("not: valid: [yaml\n"), 0o644); err != nil {
		t.Fatalf("writing invalid config: %v", err)
	}
	handle, err := acquireLock(paths, lockHolder{
		PID:       os.Getpid(),
		Project:   root,
		StartedAt: "2026-12-14T10:00:00Z",
		Version:   "0.1.0",
		Address:   "127.0.0.1:41731",
		Config:    paths.Config,
	})
	if err != nil {
		t.Fatalf("acquireLock: %v", err)
	}
	defer func() { _ = handle.release() }()

	configBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.Config)...)
	lockBefore := append([]byte(nil), hostCfgTestReadFile(t, paths.Lock)...)
	dirBefore := setupTestDirectorySnapshot(t, paths.Dir)

	result := setupTestRunSetup(t, root, setupOptions{MCP: true}, setupTestMissingGlobal(t), setupTestInfo(t))
	setupTestRequireFailure(t, result, "lock-held", 1)
	for _, fragment := range []string{
		fmt.Sprintf("pid %d", os.Getpid()),
		"started_at 2026-12-14T10:00:00Z",
		"address 127.0.0.1:41731",
	} {
		if !strings.Contains(result.Error, fragment) {
			t.Errorf("lock-held error = %q, missing %q", result.Error, fragment)
		}
	}
	if got := hostCfgTestReadFile(t, paths.Config); !bytes.Equal(got, configBefore) {
		t.Errorf("config was rewritten while lock held")
	}
	if got := hostCfgTestReadFile(t, paths.Lock); !bytes.Equal(got, lockBefore) {
		t.Errorf("lock file was rewritten while lock held")
	}
	if got := setupTestDirectorySnapshot(t, paths.Dir); !reflect.DeepEqual(got, dirBefore) {
		t.Errorf("runtime directory changed while lock held:\nbefore: %v\nafter: %v", dirBefore, got)
	}
}

// TestSetupMCPInvalidPreservesCompletedWorkAndSkipsManagedFile checks .mcp.json failure keeps setup artifacts and writes no managed file.
func TestSetupMCPInvalidPreservesCompletedWorkAndSkipsManagedFile(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	info := setupTestInfo(t)
	existing := []byte("{\"mcpServers\": [oops\n")
	if err := os.WriteFile(paths.MCP, existing, 0o644); err != nil {
		t.Fatalf("writing .mcp.json: %v", err)
	}
	daemon := "systemd"
	result := setupTestRunSetup(t, root, setupOptions{Daemon: &daemon, MCP: true}, setupTestMissingGlobal(t), info)
	setupTestRequireFailure(t, result, "mcp-config-invalid", 2)

	if got := hostCfgTestReadFile(t, paths.MCP); !bytes.Equal(got, existing) {
		t.Errorf(".mcp.json = %q, want unchanged %q", got, existing)
	}
	cfg := setupTestConfig(t, paths.Config)
	if cfg.Host.Daemon != daemon {
		t.Errorf("host.daemon = %q, want %q", cfg.Host.Daemon, daemon)
	}
	setupTestRequireTrainTables(t, paths.Database)
	setupTestRequireFile(t, paths.Fingerprint)
	managedPath := filepath.Join(info.HomeDir, ".config", "systemd", "user", managedSlug(root)+".service")
	setupTestRequireMissing(t, managedPath)
}

// TestSetupPermissionErrorsMapToSetupPermission checks filesystem permission failures classify as setup-permission.
func TestSetupPermissionErrorsMapToSetupPermission(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: filesystem permission checks are bypassed")
	}

	t.Run("create runtime directory", func(t *testing.T) {
		root := t.TempDir()
		if err := os.Chmod(root, 0o555); err != nil {
			t.Fatalf("chmod root: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(root, 0o755) })
		paths := setupTestPaths(root)
		result := setupTestRunSetup(t, root, setupOptions{MCP: false}, setupTestMissingGlobal(t), setupTestInfo(t))
		setupTestRequireFailure(t, result, "setup-permission", 2)
		if !strings.Contains(result.Error, paths.Dir) {
			t.Errorf("setup-permission error = %q, want path %q", result.Error, paths.Dir)
		}
	})

	t.Run("write project config", func(t *testing.T) {
		root := t.TempDir()
		paths := setupTestPaths(root)
		if err := ensureRuntimeDir(paths); err != nil {
			t.Fatalf("ensureRuntimeDir: %v", err)
		}
		for _, dir := range []string{paths.Logs, paths.Backups, paths.Tmp, paths.Worktrees} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatalf("creating %s: %v", dir, err)
			}
		}
		if err := os.WriteFile(filepath.Join(paths.Dir, ".gitignore"), []byte("*\n!.gitignore\n"), 0o644); err != nil {
			t.Fatalf("writing .gitignore: %v", err)
		}
		if err := os.WriteFile(paths.Lock, nil, 0o644); err != nil {
			t.Fatalf("creating lock file: %v", err)
		}
		if err := os.Chmod(paths.Dir, 0o555); err != nil {
			t.Fatalf("chmod runtime dir: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(paths.Dir, 0o755) })
		result := setupTestRunSetup(t, root, setupOptions{MCP: false}, setupTestMissingGlobal(t), setupTestInfo(t))
		setupTestRequireFailure(t, result, "setup-permission", 2)
		if !strings.Contains(result.Error, paths.Config) {
			t.Errorf("setup-permission error = %q, want path %q", result.Error, paths.Config)
		}
		setupTestRequireMissing(t, paths.Config)
	})
}

// TestSetupAppliesGlobalConfigValues checks setup copies global configuration defaults into the generated project config.
func TestSetupAppliesGlobalConfigValues(t *testing.T) {
	root := t.TempDir()
	paths := setupTestPaths(root)
	info := setupTestInfo(t)
	globalPath := filepath.Join(t.TempDir(), "global.yaml")
	body := "host:\n  backup-keep: 7\n  daemon: none\n  mcp-client-name: global-client\n"
	if err := os.WriteFile(globalPath, []byte(body), 0o644); err != nil {
		t.Fatalf("writing global config: %v", err)
	}
	result := setupTestRunSetup(t, root, setupOptions{MCP: true}, globalPath, info)
	if result.Error != "" {
		t.Fatalf("setup error = %s", result.Error)
	}
	cfg := setupTestConfig(t, paths.Config)
	port := setupTestConfigPort(t, cfg)
	if want := renderProjectConfig(port, 7, "none", "global-client"); !bytes.Equal(hostCfgTestReadFile(t, paths.Config), want) {
		t.Errorf("config = %q, want template %q", hostCfgTestReadFile(t, paths.Config), want)
	}
	entry, ok := setupTestMCPEntryForClient(t, paths.MCP, "global-client")
	want := mcpServerEntry{Type: "http", URL: fmt.Sprintf("http://127.0.0.1:%d/mcp/train", port)}
	if !ok || entry != want {
		t.Errorf("MCP entry = %+v (present %v), want %+v", entry, ok, want)
	}
}

// TestSetupInvalidHTTPConfigurationReportsConfigError checks setup rejects invalid HTTP entries and endpoint routing before serving.
func TestSetupInvalidHTTPConfigurationReportsConfigError(t *testing.T) {
	port := hostCfgTestFreePort(t)
	base := string(renderProjectConfig(port, 5, "none", "merge-train"))
	cases := []struct {
		name    string
		mutate  func(*testing.T, string) string
		wantKey string
	}{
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
			root := t.TempDir()
			paths := setupTestPaths(root)
			body := tc.mutate(t, base)
			hostCfgTestWriteFile(t, paths.Config, []byte(body))
			result := setupTestRunSetup(t, root, setupOptions{MCP: true}, setupTestMissingGlobal(t), setupTestInfo(t))
			setupTestRequireFailure(t, result, "config-error", 2)
			if !strings.Contains(result.Error, tc.wantKey) {
				t.Errorf("setup error = %q, want key %q", result.Error, tc.wantKey)
			}
			setupTestRequireMissing(t, paths.MCP)
		})
	}
}

// TestSetupCustomMCPPathIPv6RegistersURL checks setup writes .mcp.json with the configured custom path and IPv6 address.
func TestSetupCustomMCPPathIPv6RegistersURL(t *testing.T) {
	port := hostTestFreeIPv6Port(t)
	root := t.TempDir()
	paths := setupTestPaths(root)
	body := string(renderProjectConfig(port, 5, "none", "merge-train"))
	body = hostValidateTestSetLine(t, body, "address", fmt.Sprintf("\"[::1]:%d\"", port))
	body = hostTestReplaceOnce(t, body, "/mcp/train", "/mcp/stream")
	hostCfgTestWriteFile(t, paths.Config, []byte(body))
	result := setupTestRunSetup(t, root, setupOptions{MCP: true}, setupTestMissingGlobal(t), setupTestInfo(t))
	if result.Error != "" {
		t.Fatalf("setup error = %s", result.Error)
	}
	entry := setupTestMCPEntry(t, paths.MCP)
	want := mcpServerEntry{Type: "http", URL: fmt.Sprintf("http://[::1]:%d/mcp/stream", port)}
	if entry != want {
		t.Errorf(".mcp.json entry = %+v, want %+v", entry, want)
	}
}

// TestSetupExtraListenerMCPURL checks setup derives the .mcp.json URL from the listener carrying the MCP endpoint.
func TestSetupExtraListenerMCPURL(t *testing.T) {
	loopbackPort, extraPort := hostTestDistinctIPv4Ports(t)
	root := t.TempDir()
	paths := setupTestPaths(root)
	body := string(renderProjectConfig(loopbackPort, 5, "none", "merge-train"))
	body = hostTestInsertExtraListener(t, body, extraPort)
	body = hostTestReplaceOnce(t, body, "    api:\n      listener: loopback\n", "    api:\n      listener: extra\n")
	hostCfgTestWriteFile(t, paths.Config, []byte(body))
	result := setupTestRunSetup(t, root, setupOptions{MCP: true}, setupTestMissingGlobal(t), setupTestInfo(t))
	if result.Error != "" {
		t.Fatalf("setup error = %s", result.Error)
	}
	entry := setupTestMCPEntry(t, paths.MCP)
	want := mcpServerEntry{Type: "http", URL: fmt.Sprintf("http://127.0.0.1:%d/mcp/train", extraPort)}
	if entry != want {
		t.Errorf(".mcp.json entry = %+v, want %+v", entry, want)
	}
}
