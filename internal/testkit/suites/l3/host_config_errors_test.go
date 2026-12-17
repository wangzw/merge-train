package l3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

type hostConfigErrorCase struct {
	name              string
	mutate            func(t *testing.T, config string, port int) string
	key               string
	value             string
	valueIsConfigPath bool
}

// TestHostConfigErrorsMatrix checks every host configuration defect exits 2 with its key and rejected value.
func TestHostConfigErrorsMatrix(t *testing.T) {
	const defaultDSN = "file:.merge-train/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	mutatedDSN := "file:elsewhere/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	apiBlock := "    api:\n      listener: loopback\n      prefixes: [\"/api\", \"/mcp\"]\n      max-body-bytes: 1048576\n"
	mcpServerBlock := "mcp:\n  max-result-bytes: 1048576\n  max-event-bytes: 1048576\n  servers:\n    train:\n      endpoint: api\n      path: /mcp/train\n"
	cases := []hostConfigErrorCase{
		{
			name: "write-timeout must be zero",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "write-timeout: 0s", "write-timeout: 30s")
			},
			key:   "http.listeners.loopback.write-timeout",
			value: "30s",
		},
		{
			name: "write-timeout needs a unit",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "write-timeout: 0s", "write-timeout: \"0\"")
			},
			key:   "http.listeners.loopback.write-timeout",
			value: "0",
		},
		{
			name: "max-result-bytes below lower bound",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "max-result-bytes: 1048576", "max-result-bytes: 1048575")
			},
			key:   "mcp.max-result-bytes",
			value: "1048575",
		},
		{
			name: "max-event-bytes below lower bound",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "max-event-bytes: 1048576", "max-event-bytes: 262143")
			},
			key:   "mcp.max-event-bytes",
			value: "262143",
		},
		{
			name: "dsn outside runtime directory",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, defaultDSN, mutatedDSN)
			},
			key:   "db.sqlite.dsn",
			value: mutatedDSN,
		},
		{
			name: "api prefixes miss mcp",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, `prefixes: ["/api", "/mcp"]`, `prefixes: ["/api"]`)
			},
			key:   "http.endpoints.api.prefixes",
			value: `["/api"]`,
		},
		{
			name: "ops prefixes miss ready",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, `prefixes: ["/health", "/ready", "/openapi.json"]`, `prefixes: ["/health", "/openapi.json"]`)
			},
			key:   "http.endpoints.ops.prefixes",
			value: `["/health","/openapi.json"]`,
		},
		{
			name: "missing api endpoint",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, apiBlock, "")
			},
			key:   "http.endpoints.api",
			value: "",
		},
		{
			name: "endpoint references missing listener",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "    api:\n      listener: loopback", "    api:\n      listener: missing")
			},
			key:   "http.endpoints.api.listener",
			value: "missing",
		},
		{
			name: "missing mcp train server",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, mcpServerBlock, "mcp:\n  max-result-bytes: 1048576\n  max-event-bytes: 1048576\n")
			},
			key:   "mcp.servers.train",
			value: "",
		},
		{
			name: "mcp path outside endpoint prefixes",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "path: /mcp/train", "path: /other/train")
			},
			key:   "mcp.servers.train.path",
			value: "/other/train",
		},
		{
			name: "ops endpoint not declared",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "\n  endpoint: ops\n", "\n  endpoint: missing\n")
			},
			key:   "ops.endpoint",
			value: "missing",
		},
		{
			name: "github owner empty",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "  owner: example\n", "  owner: \"\"\n")
			},
			key:   "github.owner",
			value: "",
		},
		{
			name: "github repo empty",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "  repo: project\n", "  repo: \"\"\n")
			},
			key:   "github.repo",
			value: "",
		},
		{
			name: "listen address not loopback",
			mutate: func(t *testing.T, config string, port int) string {
				return hostLifecycleReplace(t, config, fmt.Sprintf("address: 127.0.0.1:%d", port), fmt.Sprintf("address: 0.0.0.0:%d", port))
			},
			key:   "http.listeners.loopback.address",
			value: "",
		},
		{
			name: "listen port zero",
			mutate: func(t *testing.T, config string, port int) string {
				return hostLifecycleReplace(t, config, fmt.Sprintf("address: 127.0.0.1:%d", port), "address: 127.0.0.1:0")
			},
			key:   "http.listeners.loopback.address",
			value: "127.0.0.1:0",
		},
		{
			name: "drain timeout not greater than 30s",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "drain-timeout: 40s", "drain-timeout: 30s")
			},
			key:   "http.listeners.loopback.drain-timeout",
			value: "30s",
		},
		{
			name: "backup keep zero",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "backup-keep: 5", "backup-keep: 0")
			},
			key:   "host.backup-keep",
			value: "0",
		},
		{
			name: "unsupported managed daemon",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, "daemon: none", "daemon: upstart")
			},
			key:   "host.daemon",
			value: "upstart",
		},
		{
			name: "log output outside logs directory",
			mutate: func(t *testing.T, config string, _ int) string {
				return hostLifecycleReplace(t, config, ".merge-train/logs/daemon.log", ".merge-train/tmp/daemon.log")
			},
			key:   "log.outputs[0].path",
			value: ".merge-train/tmp/daemon.log",
		},
		{
			name: "malformed yaml",
			mutate: func(t *testing.T, config string, _ int) string {
				return "host: [\n"
			},
			key:               "config",
			valueIsConfigPath: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newHostLifecycleEnv(t)
			project := env.initProject("config-error-project")
			setup := env.setup(project, nil, "--port", strconv.Itoa(hostLifecycleFreePort(t)), "--mcp=true", "--daemon", "none")
			hostLifecycleRequireSuccess(t, "setup", setup)
			configPath := hostLifecycleConfigPath(project)
			port := hostLifecycleConfigPort(t, configPath)
			mutated := tc.mutate(t, string(hostLifecycleReadFile(t, configPath)), port)
			if tc.key == "http.listeners.loopback.address" && tc.value == "" {
				tc.value = fmt.Sprintf("0.0.0.0:%d", port)
			}
			if err := os.WriteFile(configPath, []byte(mutated), 0o644); err != nil {
				t.Fatalf("writing mutated configuration: %v", err)
			}
			configState := hostLifecycleFreezeState(t, configPath)
			mcpState := hostLifecycleFreezeState(t, hostLifecycleMCPPath(project))
			fingerprintState := hostLifecycleFreezeState(t, hostLifecycleFingerprintPath(project))
			dbState := hostLifecycleFreezeState(t, hostLifecycleStateDBPath(project))
			backupsBefore := hostLifecycleBackupNames(t, project)

			result := env.runProjectCommand(project, configPath, nil, testkit.HangTimeout, "serve")
			wantPrefix := "config-error: " + tc.key + " (" + tc.value + ")"
			if tc.valueIsConfigPath {
				wantPrefix = "config-error: config (" + configPath + ")"
			}
			hostLifecycleRequireFailure(t, "serve invalid config", result, 2, "config-error", wantPrefix)
			hostLifecycleRequireUnchanged(t, configPath, configState)
			hostLifecycleRequireUnchanged(t, hostLifecycleMCPPath(project), mcpState)
			hostLifecycleRequireUnchanged(t, hostLifecycleFingerprintPath(project), fingerprintState)
			hostLifecycleRequireUnchanged(t, hostLifecycleStateDBPath(project), dbState)
			if backups := hostLifecycleBackupNames(t, project); !reflect.DeepEqual(backups, backupsBefore) {
				t.Errorf("backups = %v, want unchanged %v", backups, backupsBefore)
			}
			hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))
		})
	}
}

// TestHostConfigErrorsBoundaryValuesAccepted checks boundary values outside the error matrix still pass validation.
func TestHostConfigErrorsBoundaryValuesAccepted(t *testing.T) {
	env := newHostLifecycleEnv(t)
	project := env.initProject("config-boundary-project")
	port := hostLifecycleFreePort(t)
	configPath := hostLifecycleConfigPath(project)
	text := hostLifecycleRenderConfig(port, 1, "none", "merge-train")
	text = hostLifecycleReplace(t, text, "drain-timeout: 40s", "drain-timeout: 31s")
	text = hostLifecycleReplace(t, text, "max-event-bytes: 1048576", "max-event-bytes: 262144")
	hostLifecycleWriteFile(t, configPath, []byte(text))
	configState := hostLifecycleFreezeState(t, configPath)

	result := env.runProjectCommand(project, configPath, nil, testkit.HangTimeout, "migrate")
	hostLifecycleRequireSuccess(t, "migrate with boundary values", result)
	hostLifecycleRequireUnchanged(t, configPath, configState)
	hostLifecycleRequireFile(t, hostLifecycleFingerprintPath(project))
	hostLifecycleRequireTrainTables(t, hostLifecycleStateDBPath(project))
	if backups := hostLifecycleBackupNames(t, project); len(backups) != 0 {
		t.Errorf("backups = %v, want none", backups)
	}
}

// TestHostConfigErrorsSetupCategories checks setup, migrate and serve error identifiers around the config matrix.
func TestHostConfigErrorsSetupCategories(t *testing.T) {
	t.Run("not-a-project", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		plain := filepath.Join(env.baseDir, "not-a-project")
		if err := os.MkdirAll(plain, 0o755); err != nil {
			t.Fatalf("creating plain directory: %v", err)
		}
		before := hostLifecycleTreeSnapshot(t, plain)
		result := env.runCLI(plain, nil, testkit.HangTimeout, "--project", plain, "--config", filepath.Join(plain, ".merge-train", "config.yaml"), "setup")
		hostLifecycleRequireFailure(t, "setup outside git worktree", result, 2, "not-a-project", plain)
		if after := hostLifecycleTreeSnapshot(t, plain); !reflect.DeepEqual(after, before) {
			t.Errorf("plain directory changed: before %v after %v", before, after)
		}
		hostLifecycleRequireMissing(t, filepath.Join(plain, ".merge-train"))
	})

	t.Run("setup invalid daemon flag", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("invalid-daemon-flag")
		result := env.setup(project, nil, "--daemon", "upstart", "--mcp=false")
		hostLifecycleRequireFailure(t, "setup with invalid daemon flag", result, 2, "config-error", "config-error: host.daemon (upstart)")
		hostLifecycleRequireMissing(t, hostLifecycleConfigPath(project))
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
	})

	t.Run("setup permission denied", func(t *testing.T) {
		var (
			env     *hostLifecycleEnv
			project string
			uid     uint32
			gid     uint32
			asUID   bool
		)
		if os.Geteuid() == 0 {
			uid, gid = hostConfigErrorsUnprivilegedIDs(t)
			env = hostConfigErrorsNewUnprivilegedEnv(t, uid, gid)
			project = env.initProject("setup-permission")
			asUID = true
		} else {
			env = newHostLifecycleEnv(t)
			project = env.initProject("setup-permission")
		}
		sentinel := filepath.Join(project, "README.md")
		if err := os.WriteFile(sentinel, []byte("keep\n"), 0o644); err != nil {
			t.Fatalf("writing project sentinel file: %v", err)
		}
		if asUID {
			hostConfigErrorsChownTree(t, project, uid, gid)
		}
		if err := os.Chmod(project, 0o555); err != nil {
			t.Fatalf("making project directory read-only: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(project, 0o755) })
		sentinelState := hostLifecycleFreezeState(t, sentinel)
		before := hostLifecycleTreeSnapshot(t, project)
		var result hostLifecycleCLIResult
		if asUID {
			result = hostConfigErrorsRunAs(t, env.binary, project, env.env(), uid, gid, testkit.HangTimeout,
				"--project", project, "--config", hostLifecycleConfigPath(project), "setup", "--mcp=false")
		} else {
			result = env.setup(project, nil, "--mcp=false")
		}
		hostLifecycleRequireFailure(t, "setup permission denied", result, 2, "setup-permission", filepath.Join(project, ".merge-train"))
		if after := hostLifecycleTreeSnapshot(t, project); !reflect.DeepEqual(after, before) {
			t.Errorf("project tree changed after permission failure: before %v after %v", before, after)
		}
		hostLifecycleRequireMissing(t, filepath.Join(project, ".merge-train"))
		hostLifecycleRequireUnchanged(t, sentinel, sentinelState)
	})

	t.Run("startup failed", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("startup-failed")
		port := hostLifecycleFreePort(t)
		configPath := hostLifecycleConfigPath(project)
		hostLifecycleWriteFile(t, configPath, []byte(hostLifecycleRenderConfig(port, 5, "none", "merge-train")))
		configState := hostLifecycleFreezeState(t, configPath)
		logPath := filepath.Join(hostLifecycleLogsDir(project), "daemon.log")
		if err := os.MkdirAll(logPath, 0o755); err != nil {
			t.Fatalf("creating blocking log directory: %v", err)
		}
		result := env.runProjectCommand(project, configPath, nil, testkit.HangTimeout, "serve")
		hostLifecycleRequireFailure(t, "serve with unopenable log output", result, 1, "startup-failed", "daemon.log")
		hostLifecycleRequireUnchanged(t, configPath, configState)
		hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
	})

	t.Run("managed config failed", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("managed-config-failed")
		blocked := filepath.Join(env.home, ".config")
		hostLifecycleWriteFile(t, blocked, []byte("not a directory\n"))
		blockedState := hostLifecycleFreezeState(t, blocked)
		port := hostLifecycleFreePort(t)
		result := env.setup(project, nil, "--port", strconv.Itoa(port), "--daemon", "systemd", "--mcp=false")
		managed := filepath.Join(env.home, ".config", "systemd", "user", hostLifecycleSlug(project)+".service")
		hostLifecycleRequireFailure(t, "setup managed config failure", result, 2, "managed-config-failed", managed)
		hostLifecycleRequireUnchanged(t, blocked, blockedState)
		hostLifecycleRequireFile(t, hostLifecycleConfigPath(project))
		hostLifecycleRequireFile(t, hostLifecycleStateDBPath(project))
		hostLifecycleRequireFile(t, hostLifecycleFingerprintPath(project))
		hostLifecycleRequireMissing(t, managed)
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
		doc := hostLifecycleParseConfig(t, hostLifecycleConfigPath(project))
		if got := hostLifecycleStringAt(t, doc, "host", "daemon"); got != "systemd" {
			t.Errorf("host.daemon = %q, want systemd persisted", got)
		}
	})

	t.Run("migrate missing config", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("migrate-missing-config")
		configPath := hostLifecycleConfigPath(project)
		result := env.runProjectCommand(project, configPath, nil, testkit.HangTimeout, "migrate")
		hostLifecycleRequireFailure(t, "migrate without config", result, 2, "config-error", configPath, "setup")
		hostLifecycleRequireMissing(t, configPath)
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
		hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))
	})

	t.Run("serve missing config", func(t *testing.T) {
		env := newHostLifecycleEnv(t)
		project := env.initProject("serve-missing-config")
		configPath := hostLifecycleConfigPath(project)
		result := env.runProjectCommand(project, configPath, nil, testkit.HangTimeout, "serve")
		hostLifecycleRequireFailure(t, "serve without config", result, 2, "config-error", configPath, "setup")
		hostLifecycleRequireMissing(t, configPath)
		hostLifecycleRequireMissing(t, hostLifecycleMCPPath(project))
		hostLifecycleRequireMissing(t, hostLifecycleRuntimeRecordPath(project))
	})
}

func hostConfigErrorsUnprivilegedIDs(t *testing.T) (uint32, uint32) {
	t.Helper()
	if account, err := user.Lookup("nobody"); err == nil {
		uid, uidErr := strconv.ParseUint(account.Uid, 10, 32)
		gid, gidErr := strconv.ParseUint(account.Gid, 10, 32)
		if uidErr == nil && gidErr == nil {
			return uint32(uid), uint32(gid)
		}
	}
	return 65534, 65534
}

func hostConfigErrorsChownTree(t *testing.T, root string, uid, gid uint32) {
	t.Helper()
	err := filepath.Walk(root, func(path string, _ os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		return os.Lchown(path, int(uid), int(gid))
	})
	if err != nil {
		t.Fatalf("assigning project tree %s to uid %d gid %d: %v", root, uid, gid, err)
	}
}

func hostConfigErrorsNewUnprivilegedEnv(t *testing.T, uid, gid uint32) *hostLifecycleEnv {
	t.Helper()
	baseParent := os.TempDir()
	if info, err := os.Stat("/tmp"); err == nil && info.IsDir() && info.Mode().Perm()&0o001 != 0 {
		baseParent = "/tmp"
	}
	base, err := os.MkdirTemp(baseParent, "merge-train-setup-permission-*")
	if err != nil {
		t.Fatalf("creating unprivileged test directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if err := os.Chmod(base, 0o755); err != nil {
		t.Fatalf("opening unprivileged test directory %s: %v", base, err)
	}
	home := filepath.Join(base, "home")
	xdg := filepath.Join(base, "xdg")
	tmp := filepath.Join(base, "tmp")
	gitConfig := filepath.Join(base, "gitconfig")
	for _, dir := range []string{home, xdg, tmp} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating isolated directory %s: %v", dir, err)
		}
		if err := os.Lchown(dir, int(uid), int(gid)); err != nil {
			t.Fatalf("assigning %s to uid %d: %v", dir, uid, err)
		}
	}
	if err := os.WriteFile(gitConfig, nil, 0o600); err != nil {
		t.Fatalf("creating isolated git configuration: %v", err)
	}
	if err := os.Lchown(gitConfig, int(uid), int(gid)); err != nil {
		t.Fatalf("assigning git configuration to uid %d: %v", uid, err)
	}
	data, err := os.ReadFile(testkit.BuildBinary(t))
	if err != nil {
		t.Fatalf("reading merge-train binary: %v", err)
	}
	binary := filepath.Join(base, "merge-train")
	if err := os.WriteFile(binary, data, 0o755); err != nil {
		t.Fatalf("copying merge-train binary to %s: %v", binary, err)
	}
	return &hostLifecycleEnv{t: t, binary: binary, baseDir: base, home: home, xdg: xdg, tmp: tmp, gitConfig: gitConfig}
}

func hostConfigErrorsRunAs(t *testing.T, binary, dir string, env []string, uid, gid uint32, timeout time.Duration, args ...string) hostLifecycleCLIResult {
	t.Helper()
	if timeout <= 0 {
		timeout = testkit.HangTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	command := exec.CommandContext(ctx, binary, args...)
	command.Dir = dir
	command.Env = env
	command.WaitDelay = 2 * time.Second
	command.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{Uid: uid, Gid: gid, Groups: []uint32{gid}},
	}
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	runErr := command.Run()
	result := hostLifecycleCLIResult{stdout: stdout.String(), stderr: stderr.String()}
	if runErr == nil {
		return result
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		t.Fatalf("merge-train %s as uid %d: %v\nstdout:\n%s\nstderr:\n%s",
			strings.Join(args, " "), uid, ctxErr, result.stdout, result.stderr)
	}
	var exitErr *exec.ExitError
	if errors.As(runErr, &exitErr) && exitErr.ExitCode() >= 0 {
		result.code = exitErr.ExitCode()
		return result
	}
	t.Fatalf("merge-train %s could not run as uid %d: %v\nstdout:\n%s\nstderr:\n%s",
		strings.Join(args, " "), uid, runErr, result.stdout, result.stderr)
	return result
}
