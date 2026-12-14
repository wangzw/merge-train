package testkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	yamlv3 "go.yaml.in/yaml/v3"
)

const (
	l3DefaultPollInterval   = "100ms"
	l3DefaultFailureTimeout = "60s"
	l3StateDSN              = "file:.merge-train/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	l3DrainMargin           = 5 * time.Second
	l3PortRangeStart        = 10000
	l3PortRangeEnd          = 19999
)

type l3ConfigInfo struct {
	address      string
	baseURL      string
	drainTimeout time.Duration
	logPath      string
}

type l3RuntimeRecord struct {
	PID int `json:"pid"`
}

func l3ConfigPath(projectDir string) string {
	return filepath.Join(projectDir, ".merge-train", "config.yaml")
}

func l3RuntimeRecordPath(projectDir string) string {
	return filepath.Join(projectDir, ".merge-train", "runtime.json")
}

func readL3RuntimePID(projectDir string) (int, error) {
	data, err := os.ReadFile(l3RuntimeRecordPath(projectDir))
	if err != nil {
		return 0, err
	}
	var record l3RuntimeRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return 0, err
	}
	if record.PID <= 0 {
		return 0, errors.New("runtime record has no pid")
	}
	return record.PID, nil
}

func (h *Harness) l3Env() ([]string, error) {
	envRoot := filepath.Join(h.tempDir, "l3-env")
	home := filepath.Join(envRoot, "home")
	xdg := filepath.Join(envRoot, "xdg")
	gitConfig := filepath.Join(envRoot, "gitconfig")
	for _, dir := range []string{home, xdg} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("creating isolated L3 environment directory %s: %w", dir, err)
		}
	}
	if _, err := os.Stat(gitConfig); errors.Is(err, os.ErrNotExist) {
		if err := os.WriteFile(gitConfig, nil, 0o600); err != nil {
			return nil, fmt.Errorf("creating isolated git configuration: %w", err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("inspecting isolated git configuration: %w", err)
	}
	pathValue := os.Getenv("PATH")
	if pathValue == "" {
		pathValue = "/usr/local/bin:/usr/bin:/bin"
	}
	env := []string{
		"HOME=" + home,
		"XDG_CONFIG_HOME=" + xdg,
		"GIT_CONFIG_GLOBAL=" + gitConfig,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
		"MERGE_TRAIN_GITHUB_TOKEN=" + h.opt.githubToken,
		"PATH=" + pathValue,
		"LC_ALL=C",
		"TZ=UTC",
	}
	if tmpDir := os.Getenv("TMPDIR"); tmpDir != "" {
		env = append(env, "TMPDIR="+tmpDir)
	}
	return env, nil
}

// l3AcquirePortLock serializes L3 port reservation and startup across test processes.
func l3AcquirePortLock() (func(), error) {
	path := filepath.Join(os.TempDir(), fmt.Sprintf("merge-train-testkit-l3-port-%d.lock", os.Getuid()))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX)
		if err == nil {
			break
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		_ = file.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		_ = file.Close()
	}, nil
}

// l3ReserveLoopbackPort picks a free port below the ephemeral range so parallel
// :0 listeners cannot take it between setup probing the port and serve binding it.
func l3ReserveLoopbackPort(seed string) (int, error) {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(seed))
	size := l3PortRangeEnd - l3PortRangeStart + 1
	offset := int(hash.Sum32() % uint32(size))
	var lastErr error
	for i := 0; i < size; i++ {
		port := l3PortRangeStart + (offset+i)%size
		listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			lastErr = err
			continue
		}
		if err := listener.Close(); err != nil {
			return 0, err
		}
		return port, nil
	}
	return 0, fmt.Errorf("no free loopback port in %d-%d: %w", l3PortRangeStart, l3PortRangeEnd, lastErr)
}

func (h *Harness) prepareL3Project(ctx context.Context, binary string) (l3ConfigInfo, error) {
	port, err := l3ReserveLoopbackPort(h.projectDir)
	if err != nil {
		return l3ConfigInfo{}, fmt.Errorf("reserving loopback port for merge-train serve: %w", err)
	}
	env, err := h.l3Env()
	if err != nil {
		return l3ConfigInfo{}, err
	}
	configPath := l3ConfigPath(h.projectDir)
	stdout, stderr, code, err := RunCLI(ctx, binary, h.projectDir, env,
		"--project", h.projectDir,
		"--config", configPath,
		"setup",
		"--mcp=false",
		"--daemon", "none",
		"--port", strconv.Itoa(port),
	)
	if err != nil {
		return l3ConfigInfo{}, fmt.Errorf("running merge-train setup: %w", err)
	}
	if code != 0 {
		return l3ConfigInfo{}, fmt.Errorf("merge-train setup failed with exit code %d\nstdout:\n%s\nstderr:\n%s",
			code, strings.TrimSpace(stdout), strings.TrimSpace(stderr))
	}
	document, err := readL3ConfigDocument(configPath)
	if err != nil {
		return l3ConfigInfo{}, err
	}
	setupLogOutputs, ok := lookupConfigPath(document, "log.outputs")
	if !ok || setupLogOutputs == nil {
		return l3ConfigInfo{}, errors.New("testkit: setup configuration is missing log.outputs")
	}
	setupLogOutputs = normalizeConfigValue(setupLogOutputs)
	if err := setConfigPath(document, "train.poll-interval", l3DefaultPollInterval); err != nil {
		return l3ConfigInfo{}, err
	}
	if err := setConfigPath(document, "train.failure-timeout", l3DefaultFailureTimeout); err != nil {
		return l3ConfigInfo{}, err
	}
	if err := applyL3ConfigSteps(document, h.opt.steps); err != nil {
		return l3ConfigInfo{}, err
	}
	mandatory := []struct {
		key   string
		value any
	}{
		{"github.owner", h.githubOwner},
		{"github.repo", h.githubRepo},
		{"github.base-url", h.fake.URL()},
		{"db.sqlite.dsn", l3StateDSN},
		{"http.listeners.loopback.address", "127.0.0.1:" + strconv.Itoa(port)},
	}
	for _, item := range mandatory {
		if err := setConfigPath(document, item.key, item.value); err != nil {
			return l3ConfigInfo{}, err
		}
	}
	if !l3LogOutputsValid(document) {
		if err := setConfigPath(document, "log.outputs", setupLogOutputs); err != nil {
			return l3ConfigInfo{}, err
		}
	}
	if err := writeL3ConfigDocument(configPath, document); err != nil {
		return l3ConfigInfo{}, err
	}
	return h.l3ConfigInfoFromDocument(document)
}

func (h *Harness) readL3ConfigInfo() (l3ConfigInfo, error) {
	document, err := readL3ConfigDocument(l3ConfigPath(h.projectDir))
	if err != nil {
		return l3ConfigInfo{}, err
	}
	return h.l3ConfigInfoFromDocument(document)
}

func (h *Harness) l3ConfigInfoFromDocument(document map[string]any) (l3ConfigInfo, error) {
	address, err := configStringValue(document, "http.listeners.loopback.address", "")
	if err != nil {
		return l3ConfigInfo{}, err
	}
	if strings.TrimSpace(address) == "" {
		return l3ConfigInfo{}, errors.New("testkit: L3 configuration has no loopback listen address")
	}
	drainTimeout, err := configDurationValue(document, "http.listeners.loopback.drain-timeout", 40*time.Second)
	if err != nil {
		return l3ConfigInfo{}, err
	}
	if drainTimeout <= 0 {
		drainTimeout = 40 * time.Second
	}
	return l3ConfigInfo{
		address:      address,
		baseURL:      "http://" + address,
		drainTimeout: drainTimeout,
		logPath:      l3ExtractLogPath(document, h.projectDir, h.logPath()),
	}, nil
}

func readL3ConfigDocument(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading L3 configuration %s: %w", path, err)
	}
	var raw map[string]any
	if err := yamlv3.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("decoding L3 configuration %s: %w", path, err)
	}
	if raw == nil {
		return nil, fmt.Errorf("L3 configuration %s is empty", path)
	}
	document, ok := normalizeConfigValue(raw).(map[string]any)
	if !ok {
		return nil, fmt.Errorf("L3 configuration %s is not a mapping", path)
	}
	return document, nil
}

func writeL3ConfigDocument(path string, document map[string]any) error {
	data, err := yamlv3.Marshal(document)
	if err != nil {
		return fmt.Errorf("encoding L3 configuration: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("writing L3 configuration %s: %w", path, err)
	}
	return nil
}

func applyL3ConfigSteps(document map[string]any, steps []configStep) error {
	for _, step := range steps {
		switch {
		case step.hasFile:
			override, err := readConfigOverrideFile(step.file)
			if err != nil {
				return err
			}
			mergeConfigMaps(document, override)
		case step.hasOverride:
			if err := setConfigPath(document, step.key, normalizeOverrideValue(step.value)); err != nil {
				return err
			}
		}
	}
	return nil
}

func l3LogOutputsValid(document map[string]any) bool {
	raw, ok := lookupConfigPath(document, "log.outputs")
	if !ok || raw == nil {
		return false
	}
	outputs, ok := raw.([]any)
	if !ok || len(outputs) == 0 {
		return false
	}
	sawFile := false
	for _, item := range outputs {
		output, ok := item.(map[string]any)
		if !ok {
			return false
		}
		target, _ := output["to"].(string)
		if target != "file" {
			continue
		}
		sawFile = true
		pathText, ok := output["path"].(string)
		if !ok || pathText == "" || filepath.IsAbs(pathText) {
			return false
		}
		clean := filepath.ToSlash(filepath.Clean(pathText))
		if !strings.HasPrefix(clean, ".merge-train/logs/") {
			return false
		}
	}
	return sawFile
}

func l3ExtractLogPath(document map[string]any, projectDir, fallback string) string {
	raw, ok := lookupConfigPath(document, "log.outputs")
	if !ok {
		return fallback
	}
	outputs, ok := raw.([]any)
	if !ok {
		return fallback
	}
	for _, item := range outputs {
		output, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if target, _ := output["to"].(string); target != "file" {
			continue
		}
		pathText, ok := output["path"].(string)
		if !ok || pathText == "" {
			continue
		}
		if filepath.IsAbs(pathText) {
			return filepath.Clean(pathText)
		}
		return filepath.Join(projectDir, filepath.FromSlash(pathText))
	}
	return fallback
}
