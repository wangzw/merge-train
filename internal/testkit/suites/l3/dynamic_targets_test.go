package l3

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	yamlv3 "go.yaml.in/yaml/v3"

	"github.com/wangzw/merge-train/internal/testkit"
)

type l3ptCLIProject struct {
	Binary     string
	ProjectDir string
	ConfigPath string
	Env        []string
}

func l3ptIsolatedCLIEnv(t *testing.T) (env []string, home, xdg string) {
	t.Helper()
	root := t.TempDir()
	home = filepath.Join(root, "home")
	xdg = filepath.Join(root, "xdg")
	gitConfig := filepath.Join(root, "gitconfig")
	for _, dir := range []string{home, xdg} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating isolated environment directory %s: %v", dir, err)
		}
	}
	if err := os.WriteFile(gitConfig, nil, 0o600); err != nil {
		t.Fatalf("creating isolated git config: %v", err)
	}
	pathValue := os.Getenv("PATH")
	if pathValue == "" {
		pathValue = "/usr/local/bin:/usr/bin:/bin"
	}
	env = []string{
		"HOME=" + home,
		"XDG_CONFIG_HOME=" + xdg,
		"GIT_CONFIG_GLOBAL=" + gitConfig,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
		"MERGE_TRAIN_GITHUB_TOKEN=testkit-github-token",
		"PATH=" + pathValue,
		"LC_ALL=C",
		"TZ=UTC",
	}
	if tmpDir := os.Getenv("TMPDIR"); tmpDir != "" {
		env = append(env, "TMPDIR="+tmpDir)
	}
	return env, home, xdg
}

func l3ptFreePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving loopback port: %v", err)
	}
	defer func() { _ = listener.Close() }()
	address, ok := listener.Addr().(*net.TCPAddr)
	if !ok || address.Port <= 0 {
		t.Fatalf("reserved listener address = %v, want TCP port", listener.Addr())
	}
	return address.Port
}

func l3ptNewCLIProject(t *testing.T) *l3ptCLIProject {
	t.Helper()
	binary := testkit.BuildBinary(t)
	repo := testkit.NewRepo(t)
	projectDir := repo.ProjectDir()
	env, _, _ := l3ptIsolatedCLIEnv(t)
	configPath := filepath.Join(projectDir, ".merge-train", "config.yaml")
	port := l3ptFreePort(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stdout, stderr, code, err := testkit.RunCLI(ctx, binary, projectDir, env,
		"--project", projectDir,
		"--config", configPath,
		"setup",
		"--mcp=false",
		"--daemon", "none",
		"--port", strconv.Itoa(port),
	)
	if err != nil {
		t.Fatalf("setup error = %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	if code != 0 {
		t.Fatalf("setup exit code = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	return &l3ptCLIProject{Binary: binary, ProjectDir: projectDir, ConfigPath: configPath, Env: env}
}

func l3ptReadYAMLMap(t *testing.T, path string) map[string]any {
	t.Helper()
	var document map[string]any
	if err := yamlv3.Unmarshal(l3ptReadFile(t, path), &document); err != nil {
		t.Fatalf("decoding YAML %s: %v", path, err)
	}
	if document == nil {
		t.Fatalf("YAML %s is empty", path)
	}
	return document
}

func l3ptWriteYAMLMap(t *testing.T, path string, document map[string]any) {
	t.Helper()
	data, err := yamlv3.Marshal(document)
	if err != nil {
		t.Fatalf("encoding YAML %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("writing YAML %s: %v", path, err)
	}
}

func l3ptNestedMap(t *testing.T, document map[string]any, key string) map[string]any {
	t.Helper()
	value, ok := document[key].(map[string]any)
	if !ok {
		t.Fatalf("YAML section %q = %#v, want mapping", key, document[key])
	}
	return value
}

func l3ptSetLoopbackPort(t *testing.T, document map[string]any, port int) {
	t.Helper()
	httpSection := l3ptNestedMap(t, document, "http")
	listeners := l3ptNestedMap(t, httpSection, "listeners")
	loopback := l3ptNestedMap(t, listeners, "loopback")
	loopback["address"] = fmt.Sprintf("127.0.0.1:%d", port)
}

func l3ptRequireServeConfigError(t *testing.T, project *l3ptCLIProject, fragments ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stdout, stderr, code, err := testkit.RunCLI(ctx, project.Binary, project.ProjectDir, project.Env,
		"--project", project.ProjectDir,
		"--config", project.ConfigPath,
		"serve",
	)
	if err != nil {
		t.Fatalf("serve error = %v (exit code %d)\nstdout:\n%s\nstderr:\n%s", err, code, stdout, stderr)
	}
	if code != 2 {
		t.Fatalf("serve exit code = %d, want 2\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "config-error") {
		t.Fatalf("serve stderr = %q, want config-error", stderr)
	}
	for _, fragment := range fragments {
		if !strings.Contains(stderr, fragment) {
			t.Fatalf("serve stderr = %q, want fragment %q", stderr, fragment)
		}
	}
	return stderr
}

func l3ptCommitBranch(t *testing.T, wt *testkit.Worktree, branch string, files map[string]string) string {
	t.Helper()
	head := wt.Commit(branch, files)
	wt.Push(branch)
	return head
}

func l3ptSameStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func l3ptRequireProblemTarget(t *testing.T, result l3ptResult, target string, allowed []string) l3ptProblem {
	t.Helper()
	problem := l3ptRequireProblem(t, result, http.StatusBadRequest, "invalid-request")
	if problem.Target != target {
		t.Fatalf("problem target = %q, want %q; body=%s", problem.Target, target, result.Body)
	}
	if !l3ptSameStrings(problem.AllowedTargets, allowed) {
		t.Fatalf("problem allowed_targets = %v, want %v; body=%s", problem.AllowedTargets, allowed, result.Body)
	}
	return problem
}

func l3ptDBInt(t *testing.T, h *testkit.Harness, query string, args ...any) int {
	t.Helper()
	var value int
	if err := h.ReadOnlyDB().QueryRow(query, args...).Scan(&value); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return value
}

func l3ptRecoveryWorktree(t *testing.T, h *testkit.Harness, target string) (*testkit.Worktree, string) {
	t.Helper()
	worktree := h.Repo().Worktree("recovery-" + strings.ReplaceAll(target, "/", "-"))
	head := l3ptCommitBranch(t, worktree, target, map[string]string{
		"dynamic/" + strings.ReplaceAll(target, "/", "-") + ".txt": "recovered\n",
	})
	status := l3ptGetStatus(t, h, target)
	if status.Target != target || status.TargetHead != head {
		t.Fatalf("registered target status = %+v, want target %q at %s", status, target, head)
	}
	return worktree, head
}

func l3ptInvalidateTargetBranch(t *testing.T, h *testkit.Harness, target, head string) {
	t.Helper()
	h.Repo().DeleteBranch(target)
	l3ptRequireProblem(t, l3ptSyncHTTP(t, h, target), http.StatusNotFound, "not-found")
	exists, invalid, recordedHead := l3ptTargetRecord(t, h, target)
	if !exists || !invalid {
		t.Fatalf("target %q after branch deletion = (exists=%t, invalid=%t), want retained invalid record", target, exists, invalid)
	}
	if recordedHead != head {
		t.Fatalf("invalid target %q recorded head = %q, want %q", target, recordedHead, head)
	}
}

func l3ptRequireTargetRecovered(t *testing.T, h *testkit.Harness, target, head string) {
	t.Helper()
	exists, invalid, recordedHead := l3ptTargetRecord(t, h, target)
	if !exists || invalid {
		t.Fatalf("recovered target %q record = (exists=%t, invalid=%t), want valid retained record", target, exists, invalid)
	}
	if recordedHead != head {
		t.Fatalf("recovered target %q head = %q, want %q", target, recordedHead, head)
	}
	config := l3ptGetConfig(t, h)
	if source, ok := l3ptTargetSource(t, config, target); !ok || source != "implicit" {
		t.Fatalf("recovered target %q source = %q (present=%t), want implicit", target, source, ok)
	}
	if count := l3ptDBInt(t, h, "SELECT COUNT(*) FROM targets WHERE target = ?", target); count != 1 {
		t.Fatalf("recovered target %q rows = %d, want 1", target, count)
	}
}

// TestDynamicTargetsDefaultTargetValidation checks startup validation of the default target and a missing remote default branch.
func TestDynamicTargetsDefaultTargetValidation(t *testing.T) {
	t.Run("missing default target refuses startup", func(t *testing.T) {
		project := l3ptNewCLIProject(t)
		document := l3ptReadYAMLMap(t, project.ConfigPath)
		train := l3ptNestedMap(t, document, "train")
		delete(train, "default-target")
		l3ptSetLoopbackPort(t, document, l3ptFreePort(t))
		l3ptWriteYAMLMap(t, project.ConfigPath, document)

		l3ptRequireServeConfigError(t, project, "train.default-target")
	})

	t.Run("default target outside allowed patterns refuses startup", func(t *testing.T) {
		project := l3ptNewCLIProject(t)
		document := l3ptReadYAMLMap(t, project.ConfigPath)
		train := l3ptNestedMap(t, document, "train")
		train["default-target"] = "server/other"
		l3ptSetLoopbackPort(t, document, l3ptFreePort(t))
		l3ptWriteYAMLMap(t, project.ConfigPath, document)

		stderr := l3ptRequireServeConfigError(t, project, "train.default-target", "server/other")
		if !strings.Contains(stderr, "must match allowed-targets") {
			t.Fatalf("serve stderr = %q, want allowed-targets mismatch", stderr)
		}
	})

	t.Run("missing remote default target still starts", func(t *testing.T) {
		h := l3ptStart(t,
			testkit.WithConfigOverride("train.default-target", "release/missing"),
			testkit.WithConfigOverride("train.allowed-targets", []string{"main", "release/*"}),
		)
		ready := l3ptDo(t, h, http.MethodGet, "/ready", nil)
		if ready.Status != http.StatusOK {
			t.Fatalf("/ready status = %d, want 200; body=%s", ready.Status, ready.Body)
		}
		status := l3ptGetStatus(t, h, "main")
		if status.TargetHead == "" {
			t.Fatal("allowed target main has no target head")
		}
		base := status.TargetHead

		l3ptRequireProblem(t, l3ptDo(t, h, http.MethodGet, "/api/v1/trains/release~missing/status", nil), http.StatusNotFound, "not-found")
		l3ptRequireProblem(t, l3ptSubmitHTTP(t, h, l3ptSubmitBody{
			Target:      "release/missing",
			Branch:      "train/release/missing/s1",
			Head:        base,
			Base:        base,
			Tag:         "missing",
			RequestedBy: "dynamic-test",
		}), http.StatusNotFound, "not-found")
		l3ptRequireProblem(t, l3ptDo(t, h, http.MethodGet, "/api/v1/trains/release~missing/watch", nil), http.StatusNotFound, "not-found")

		config := l3ptGetConfig(t, h)
		if config.DefaultTarget != "release/missing" {
			t.Fatalf("config default_target = %q, want release/missing", config.DefaultTarget)
		}
		if !l3ptSameStrings(config.AllowedTargets, []string{"main", "release/*"}) {
			t.Fatalf("config allowed_targets = %v, want [main release/*]", config.AllowedTargets)
		}
		if source, ok := l3ptTargetSource(t, config, "release/missing"); !ok || source != "configured" {
			t.Fatalf("default target source = %q (present=%t), want configured", source, ok)
		}
		if source, ok := l3ptTargetSource(t, config, "main"); !ok || source != "configured" {
			t.Fatalf("allowed target source = %q (present=%t), want configured", source, ok)
		}
		exists, invalid, _ := l3ptTargetRecord(t, h, "release/missing")
		if !exists || !invalid {
			t.Fatalf("default target record = (exists=%t, invalid=%t), want retained invalid record", exists, invalid)
		}
	})
}

// TestDynamicTargetsAutoRegistrationAndSource checks first status, submit and watch registration with configured and implicit sources.
func TestDynamicTargetsAutoRegistrationAndSource(t *testing.T) {
	h := l3ptStart(t,
		testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}),
		testkit.WithConfigOverride("train.max-targets", 10),
	)
	configPath := filepath.Join(h.ProjectDir(), ".merge-train", "config.yaml")
	configBefore := l3ptReadFile(t, configPath)

	mainStatus := l3ptGetStatus(t, h, "main")
	if mainStatus.TargetHead == "" {
		t.Fatal("main target has no head")
	}

	statusWorktree := h.Repo().Worktree("dynamic-status")
	statusHead := l3ptCommitBranch(t, statusWorktree, "integ/status", map[string]string{"dynamic/status.txt": "status\n"})
	statusResponse := l3ptGetStatus(t, h, "integ/status")
	if statusResponse.Target != "integ/status" || statusResponse.TargetHead != statusHead {
		t.Fatalf("status registered target = %+v, want target integ/status at %s", statusResponse, statusHead)
	}

	submitWorktree := h.Repo().Worktree("dynamic-submit")
	submitTargetHead := l3ptCommitBranch(t, submitWorktree, "integ/submit", map[string]string{"dynamic/submit-target.txt": "target\n"})
	submitSegmentHead := l3ptCommitBranch(t, submitWorktree, "train/integ/submit/s1", map[string]string{"dynamic/submit-segment.txt": "segment\n"})
	submitted := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "integ/submit",
		Branch:      "train/integ/submit/s1",
		Head:        submitSegmentHead,
		Base:        submitTargetHead,
		Tag:         "dynamic-submit",
		RequestedBy: "dynamic-test",
	})
	if submitted.State != "accepted" {
		t.Fatalf("submit auto-registered target state = %q, want accepted", submitted.State)
	}

	watchWorktree := h.Repo().Worktree("dynamic-watch")
	l3ptCommitBranch(t, watchWorktree, "integ/watch", map[string]string{"dynamic/watch.txt": "watch\n"})
	watch := l3ptOpenWatch(t, h, "integ/watch", "dynamic-watch-token")
	ready := l3ptReadReady(t, watch, "integ/watch", "dynamic-watch-token")
	if ready.Cursor < 0 {
		t.Fatalf("ready cursor = %d, want non-negative", ready.Cursor)
	}
	watch.close()

	config := l3ptGetConfig(t, h)
	if config.DefaultTarget != "main" {
		t.Fatalf("config default_target = %q, want main", config.DefaultTarget)
	}
	if !l3ptSameStrings(config.AllowedTargets, []string{"main", "integ/*"}) {
		t.Fatalf("config allowed_targets = %v, want [main integ/*]", config.AllowedTargets)
	}
	if config.MaxTargets != 10 {
		t.Fatalf("config max_targets = %d, want 10", config.MaxTargets)
	}
	if source, ok := l3ptTargetSource(t, config, "main"); !ok || source != "configured" {
		t.Fatalf("main source = %q (present=%t), want configured", source, ok)
	}
	for _, name := range []string{"integ/status", "integ/submit", "integ/watch"} {
		if source, ok := l3ptTargetSource(t, config, name); !ok || source != "implicit" {
			t.Fatalf("target %q source = %q (present=%t), want implicit", name, source, ok)
		}
	}
	if len(config.Targets) != 4 {
		t.Fatalf("config targets = %+v, want main plus three implicit targets", config.Targets)
	}
	if configAfter := l3ptReadFile(t, configPath); !bytes.Equal(configAfter, configBefore) {
		t.Fatalf("config file changed after auto registration:\nbefore:\n%s\nafter:\n%s", configBefore, configAfter)
	}
}

// TestDynamicTargetsRejectDisallowed checks out-of-pattern targets are rejected with configured patterns and unchanged state.
func TestDynamicTargetsRejectDisallowed(t *testing.T) {
	allowed := []string{"main", "integ/*"}
	h := l3ptStart(t, testkit.WithConfigOverride("train.allowed-targets", allowed))
	configPath := filepath.Join(h.ProjectDir(), ".merge-train", "config.yaml")
	configBefore := l3ptReadFile(t, configPath)
	mainStatus := l3ptGetStatus(t, h, "main")
	base := mainStatus.TargetHead
	requestsBefore := len(h.GitHub().Requests())

	for _, target := range []string{"feature/blocked", "integ/deep/branch"} {
		l3ptRequireProblemTarget(t, l3ptDo(t, h, http.MethodGet, "/api/v1/trains/"+l3ptTargetPath(target)+"/status", nil), target, allowed)
	}
	l3ptRequireProblemTarget(t, l3ptSubmitHTTP(t, h, l3ptSubmitBody{
		Target:      "feature/blocked",
		Branch:      "train/feature/blocked/s1",
		Head:        base,
		Base:        base,
		Tag:         "blocked",
		RequestedBy: "dynamic-test",
	}), "feature/blocked", allowed)
	l3ptRequireProblemTarget(t, l3ptDo(t, h, http.MethodGet, "/api/v1/trains/feature~blocked/watch", nil), "feature/blocked", allowed)
	l3ptRequireProblemTarget(t, l3ptDo(t, h, http.MethodGet, "/api/v1/trains/feature~blocked/events?since=0", nil), "feature/blocked", allowed)
	l3ptRequireProblemTarget(t, l3ptPauseHTTP(t, h, "feature/blocked", map[string]any{"reason": "hold", "requested_by": "dynamic-test"}), "feature/blocked", allowed)
	l3ptRequireProblemTarget(t, l3ptResumeHTTP(t, h, "feature/blocked", map[string]any{"requested_by": "dynamic-test"}), "feature/blocked", allowed)

	if requestsAfter := len(h.GitHub().Requests()); requestsAfter != requestsBefore {
		t.Fatalf("disallowed target calls issued %d GitHub requests, want 0", requestsAfter-requestsBefore)
	}
	if targets := l3ptDBInt(t, h, "SELECT COUNT(*) FROM targets"); targets != 1 {
		t.Fatalf("target rows after rejections = %d, want 1", targets)
	}
	if segments := l3ptDBInt(t, h, "SELECT COUNT(*) FROM segments"); segments != 0 {
		t.Fatalf("segment rows after rejections = %d, want 0", segments)
	}
	config := l3ptGetConfig(t, h)
	for _, name := range []string{"feature/blocked", "integ/deep/branch"} {
		if _, ok := l3ptTargetSource(t, config, name); ok {
			t.Fatalf("rejected target %q appears in config targets %+v", name, config.Targets)
		}
	}
	if configAfter := l3ptReadFile(t, configPath); !bytes.Equal(configAfter, configBefore) {
		t.Fatal("config file changed after rejected target calls")
	}

	allowedWorktree := h.Repo().Worktree("dynamic-allowed")
	allowedHead := l3ptCommitBranch(t, allowedWorktree, "integ/ok", map[string]string{"dynamic/allowed.txt": "allowed\n"})
	allowedStatus := l3ptGetStatus(t, h, "integ/ok")
	if allowedStatus.TargetHead != allowedHead {
		t.Fatalf("allowed target head = %q, want %q", allowedStatus.TargetHead, allowedHead)
	}
	allowedConfig := l3ptGetConfig(t, h)
	if source, ok := l3ptTargetSource(t, allowedConfig, "integ/ok"); !ok || source != "implicit" {
		t.Fatalf("allowed target source = %q (present=%t), want implicit", source, ok)
	}
}

// TestDynamicTargetsMaxTargets checks registration beyond max-targets returns conflict while existing targets keep working.
func TestDynamicTargetsMaxTargets(t *testing.T) {
	h := l3ptStart(t,
		testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}),
		testkit.WithConfigOverride("train.max-targets", 3),
	)
	wt := h.Repo().Worktree("dynamic-max")
	headOne := l3ptCommitBranch(t, wt, "integ/one", map[string]string{"dynamic/one.txt": "one\n"})
	headTwo := l3ptCommitBranch(t, wt, "integ/two", map[string]string{"dynamic/two.txt": "two\n"})
	headThree := l3ptCommitBranch(t, wt, "integ/three", map[string]string{"dynamic/three.txt": "three\n"})

	l3ptGetStatus(t, h, "main")
	statusOne := l3ptGetStatus(t, h, "integ/one")
	if statusOne.TargetHead != headOne {
		t.Fatalf("integ/one head = %q, want %q", statusOne.TargetHead, headOne)
	}
	statusTwo := l3ptGetStatus(t, h, "integ/two")
	if statusTwo.TargetHead != headTwo {
		t.Fatalf("integ/two head = %q, want %q", statusTwo.TargetHead, headTwo)
	}

	statusProblem := l3ptRequireProblem(t, l3ptDo(t, h, http.MethodGet, "/api/v1/trains/integ~three/status", nil), http.StatusConflict, "conflict")
	if statusProblem.MaxTargets != 3 {
		t.Fatalf("status conflict max_targets = %d, want 3", statusProblem.MaxTargets)
	}
	watchProblem := l3ptRequireProblem(t, l3ptDo(t, h, http.MethodGet, "/api/v1/trains/integ~three/watch", nil), http.StatusConflict, "conflict")
	if watchProblem.MaxTargets != 3 {
		t.Fatalf("watch conflict max_targets = %d, want 3", watchProblem.MaxTargets)
	}
	submitProblem := l3ptRequireProblem(t, l3ptSubmitHTTP(t, h, l3ptSubmitBody{
		Target:      "integ/three",
		Branch:      "train/integ/three/s1",
		Head:        headThree,
		Base:        headThree,
		Tag:         "over-limit",
		RequestedBy: "dynamic-test",
	}), http.StatusConflict, "conflict")
	if submitProblem.MaxTargets != 3 {
		t.Fatalf("submit conflict max_targets = %d, want 3", submitProblem.MaxTargets)
	}

	stillWorking := l3ptGetStatus(t, h, "integ/one")
	if stillWorking.TargetHead != headOne {
		t.Fatalf("existing target head after conflict = %q, want %q", stillWorking.TargetHead, headOne)
	}
	if targets := l3ptDBInt(t, h, "SELECT COUNT(*) FROM targets"); targets != 3 {
		t.Fatalf("target rows = %d, want 3", targets)
	}
	if segments := l3ptDBInt(t, h, "SELECT COUNT(*) FROM segments"); segments != 0 {
		t.Fatalf("segment rows = %d, want 0", segments)
	}
	config := l3ptGetConfig(t, h)
	if config.MaxTargets != 3 {
		t.Fatalf("config max_targets = %d, want 3", config.MaxTargets)
	}
	if len(config.Targets) != 3 {
		t.Fatalf("config targets = %+v, want exactly three targets", config.Targets)
	}
	if _, ok := l3ptTargetSource(t, config, "integ/three"); ok {
		t.Fatal("over-limit target integ/three appears in config targets")
	}
}

// TestDynamicTargetsBranchRemovalLifecycle checks target retention, invalidation, watch end, reservation release and recovery.
func TestDynamicTargetsBranchRemovalLifecycle(t *testing.T) {
	h := l3ptStart(t,
		testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}),
		testkit.WithConfigOverride("train.max-targets", 5),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 1),
	)
	mainBase, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetProtection("integ/temp", testkit.RequiredCheck{Context: "unit", AppID: 1})

	mainStatus := l3ptGetStatus(t, h, "main")
	if mainStatus.TargetHead != mainBase {
		t.Fatalf("main target head = %q, want %q", mainStatus.TargetHead, mainBase)
	}

	tempWorktree := h.Repo().Worktree("dynamic-temp-session")
	tempHead := l3ptCommitBranch(t, tempWorktree, "integ/temp", map[string]string{"dynamic/temp-target.txt": "temp\n"})
	tempSegmentHead := l3ptCommitBranch(t, tempWorktree, "train/integ/temp/s1", map[string]string{"dynamic/temp-segment.txt": "segment\n"})
	mainWorktree := h.Repo().Worktree("dynamic-main-session")
	mainSegmentHead := l3ptCommitBranch(t, mainWorktree, "train/main/m1", map[string]string{"dynamic/main-segment.txt": "main\n"})

	tempStatus := l3ptGetStatus(t, h, "integ/temp")
	if tempStatus.TargetHead != tempHead {
		t.Fatalf("integ/temp head = %q, want %q", tempStatus.TargetHead, tempHead)
	}

	tempSegment := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "integ/temp",
		Branch:      "train/integ/temp/s1",
		Head:        tempSegmentHead,
		Base:        tempHead,
		Tag:         "temp",
		RequestedBy: "dynamic-test",
	})
	if tempSegment.State != "accepted" {
		t.Fatalf("temp segment state = %q, want accepted", tempSegment.State)
	}
	h.WaitIdle()
	tempStatus = l3ptGetStatus(t, h, "integ/temp")
	tempSegmentStatus := l3ptFindSegment(t, tempStatus, tempSegment.SegmentID)
	if tempSegmentStatus.State != "checking" || tempSegmentStatus.CheckPR == nil {
		t.Fatalf("temp segment after start = %+v, want checking with check_pr", tempSegmentStatus)
	}
	tempResources := tempStatus.Resources["hosted"]
	if tempResources.Pending != 1 || tempResources.Available == nil || *tempResources.Available != 0 {
		t.Fatalf("temp hosted resources = %+v, want pending=1 available=0", tempResources)
	}

	mainSegment := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "main",
		Branch:      "train/main/m1",
		Head:        mainSegmentHead,
		Base:        mainBase,
		Tag:         "main",
		RequestedBy: "dynamic-test",
	})
	if mainSegment.State != "accepted" {
		t.Fatalf("main segment state = %q, want accepted", mainSegment.State)
	}
	h.WaitIdle()
	mainStatus = l3ptGetStatus(t, h, "main")
	mainSegmentStatus := l3ptFindSegment(t, mainStatus, mainSegment.SegmentID)
	if mainSegmentStatus.State != "accepted" || mainSegmentStatus.BlockedBy != "resources" || mainSegmentStatus.CheckPR != nil {
		t.Fatalf("main segment while temp holds capacity = %+v, want accepted blocked resources", mainSegmentStatus)
	}

	tempPR := *tempSegmentStatus.CheckPR
	h.GitHub().SetChecks(tempSegmentHead, testkit.CheckRun{
		ID: 7100, Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: 7101, HeadSHA: tempSegmentHead,
	})
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID: 7201, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: tempSegmentHead,
		CheckSuiteID: 7101, RunAttempt: 1, URL: "https://example.test/runs/7201", PullRequests: []int{tempPR},
	})
	h.GitHub().SetJobs(7201, testkit.Job{ID: 7301, RunID: 7201, Name: "unit", Status: "in_progress"})
	h.WaitIdle()
	if got := l3ptDBInt(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id = ? AND ended IS NULL", tempSegment.SegmentID); got != 1 {
		t.Fatalf("unfinished runs for temp segment before deletion = %d, want 1", got)
	}

	watch := l3ptOpenWatch(t, h, "integ/temp", "dynamic-delete-watch")
	ready := l3ptReadReady(t, watch, "integ/temp", "dynamic-delete-watch")
	if ready.Cursor < 1 {
		t.Fatalf("integ/temp ready cursor = %d, want at least 1 after segment acceptance", ready.Cursor)
	}

	h.Repo().DeleteBranch("integ/temp")
	if _, ok := h.Repo().RemoteHead("integ/temp"); ok {
		t.Fatal("remote integ/temp branch still exists after DeleteBranch")
	}
	l3ptRequireProblem(t, l3ptSyncHTTP(t, h, "integ/temp"), http.StatusNotFound, "not-found")
	l3ptWatchUntilEnd(t, watch, 10*time.Second)
	watch.close()
	urgentWaitActions(t, h)

	if pending := l3ptDBInt(t, h, "SELECT COUNT(*) FROM actions WHERE status = 'pending'"); pending != 0 {
		t.Fatalf("pending actions after target_missing voiding = %d, want 0", pending)
	}
	for _, kind := range []string{"close_check_request", "cancel_run"} {
		if got := l3ptDBInt(t, h, "SELECT COUNT(*) FROM actions WHERE target = ? AND kind = ? AND status = 'done'", "integ/temp", kind); got != 1 {
			t.Fatalf("done %s actions for target_missing = %d, want 1", kind, got)
		}
	}
	if pulls := cancelFakePulls(t, h); pulls[tempPR] != "closed" || !cancelPullCloseRequested(h, tempPR) {
		t.Fatalf("check request %d for missing target was not closed: pulls=%v", tempPR, pulls)
	}
	if count := cancelRequestCount(h, http.MethodPost, fmt.Sprintf("/repos/%s/actions/runs/7201/cancel", cancelOwnerRepo)); count != 1 {
		t.Fatalf("cancel requests for target_missing run 7201 = %d, want 1", count)
	}
	if info := cancelFakeRun(t, h, 7201); info.Status != "completed" || info.Conclusion != "cancelled" {
		t.Fatalf("fake run 7201 after target_missing cleanup = %+v, want completed cancelled", info)
	}

	exists, invalid, recordedHead := l3ptTargetRecord(t, h, "integ/temp")
	if !exists || !invalid {
		t.Fatalf("integ/temp record after branch deletion = (exists=%t, invalid=%t), want retained invalid record", exists, invalid)
	}
	if recordedHead != tempHead {
		t.Fatalf("retained target head = %q, want %q", recordedHead, tempHead)
	}
	if state := l3ptSegmentState(t, h, tempSegment.SegmentID); state != "voided" {
		t.Fatalf("temp segment state after branch deletion = %q, want voided", state)
	}
	stored := l3ptStoredEvents(t, h, "integ/temp")
	foundMissing := false
	for _, event := range stored {
		if event.Type != "target_missing" {
			continue
		}
		foundMissing = true
		if event.Payload["target"] != "integ/temp" || event.Payload["last_head"] != tempHead {
			t.Fatalf("target_missing payload = %#v, want target and last_head %s", event.Payload, tempHead)
		}
		if !l3ptContainsIntField(t, event.Payload, "voided_segments", tempSegment.SegmentID) {
			t.Fatalf("target_missing voided_segments = %#v, want segment %d", event.Payload["voided_segments"], tempSegment.SegmentID)
		}
	}
	if !foundMissing {
		t.Fatalf("no target_missing event for integ/temp among %d events", len(stored))
	}
	foundVoid := false
	for _, event := range stored {
		if event.Type != "segment_voided" {
			continue
		}
		segmentID, _ := event.Payload["segment_id"].(json.Number)
		if segmentID != "" && l3ptIntField(t, segmentID) != tempSegment.SegmentID {
			continue
		}
		if event.Payload["reason"] != "target_missing" || event.Payload["next_base"] != tempHead {
			t.Fatalf("segment_voided payload = %#v, want reason target_missing and next_base %s", event.Payload, tempHead)
		}
		foundVoid = true
	}
	if !foundVoid {
		t.Fatalf("no segment_voided event for segment %d", tempSegment.SegmentID)
	}

	config := l3ptGetConfig(t, h)
	if source, ok := l3ptTargetSource(t, config, "integ/temp"); !ok || source != "implicit" {
		t.Fatalf("invalid target source = %q (present=%t), want implicit", source, ok)
	}
	l3ptRequireProblem(t, l3ptDo(t, h, http.MethodGet, "/api/v1/trains/integ~temp/status", nil), http.StatusNotFound, "not-found")
	l3ptRequireProblem(t, l3ptDo(t, h, http.MethodGet, "/api/v1/trains/integ~temp/watch", nil), http.StatusNotFound, "not-found")
	l3ptRequireProblem(t, l3ptSubmitHTTP(t, h, l3ptSubmitBody{
		Target:      "integ/temp",
		Branch:      "train/integ/temp/s1",
		Head:        tempSegmentHead,
		Base:        tempHead,
		Tag:         "missing-target",
		RequestedBy: "dynamic-test",
	}), http.StatusNotFound, "not-found")

	l3ptSyncOK(t, h, "main")
	h.WaitIdle()
	mainStatus = l3ptGetStatus(t, h, "main")
	mainSegmentStatus = l3ptFindSegment(t, mainStatus, mainSegment.SegmentID)
	if mainSegmentStatus.State != "checking" || mainSegmentStatus.CheckPR == nil || *mainSegmentStatus.CheckPR <= 0 {
		t.Fatalf("main segment after temp reservation release = %+v, want checking with check_pr", mainSegmentStatus)
	}

	tempWorktree.Push("integ/temp")
	if remote, ok := h.Repo().RemoteHead("integ/temp"); !ok || remote != tempHead {
		t.Fatalf("recreated integ/temp head = %q (exists=%t), want %q", remote, ok, tempHead)
	}
	recovered := l3ptGetStatus(t, h, "integ/temp")
	if recovered.TargetHead != tempHead {
		t.Fatalf("recovered integ/temp head = %q, want %q", recovered.TargetHead, tempHead)
	}
	exists, invalid, _ = l3ptTargetRecord(t, h, "integ/temp")
	if !exists || invalid {
		t.Fatalf("recovered integ/temp record = (exists=%t, invalid=%t), want valid retained record", exists, invalid)
	}
	if count := l3ptDBInt(t, h, "SELECT COUNT(*) FROM targets WHERE target = ?", "integ/temp"); count != 1 {
		t.Fatalf("integ/temp target rows after recovery = %d, want 1", count)
	}
	recoveredConfig := l3ptGetConfig(t, h)
	if source, ok := l3ptTargetSource(t, recoveredConfig, "integ/temp"); !ok || source != "implicit" {
		t.Fatalf("recovered target source = %q (present=%t), want implicit", source, ok)
	}
	recoveredSegment := l3ptSubmit(t, h, l3ptSubmitBody{
		Target:      "integ/temp",
		Branch:      "train/integ/temp/s1",
		Head:        tempSegmentHead,
		Base:        tempHead,
		Tag:         "temp-recovered",
		RequestedBy: "dynamic-test",
	})
	if recoveredSegment.State != "accepted" || recoveredSegment.SegmentID == tempSegment.SegmentID {
		t.Fatalf("recovered submit = %+v, want new accepted segment", recoveredSegment)
	}
}

// TestDynamicTargetsRecoveryFirstCall checks status, submit and watch each recover a missing
// target on their own first call after the remote branch reappears.
func TestDynamicTargetsRecoveryFirstCall(t *testing.T) {
	startRecoveryHarness := func(t *testing.T) *testkit.Harness {
		t.Helper()
		return l3ptStart(t,
			testkit.WithConfigOverride("train.allowed-targets", []string{"main", "integ/*"}),
			testkit.WithConfigOverride("train.max-targets", 5),
		)
	}

	t.Run("status", func(t *testing.T) {
		h := startRecoveryHarness(t)
		target := "integ/recover-status"
		worktree, head := l3ptRecoveryWorktree(t, h, target)
		l3ptInvalidateTargetBranch(t, h, target, head)
		worktree.Push(target)

		recovered := l3ptGetStatus(t, h, target)
		if recovered.Target != target || recovered.TargetHead != head {
			t.Fatalf("recovered status = %+v, want target %q at %s", recovered, target, head)
		}
		l3ptRequireTargetRecovered(t, h, target, head)
	})

	t.Run("submit", func(t *testing.T) {
		h := startRecoveryHarness(t)
		target := "integ/recover-submit"
		worktree, targetHead := l3ptRecoveryWorktree(t, h, target)
		segmentBranch := "train/" + target + "/s1"
		segmentHead := l3ptCommitBranch(t, worktree, segmentBranch, map[string]string{"dynamic/recover-submit-segment.txt": "segment\n"})
		l3ptInvalidateTargetBranch(t, h, target, targetHead)
		worktree.Push(target)

		submitted := l3ptSubmit(t, h, l3ptSubmitBody{
			Target:      target,
			Branch:      segmentBranch,
			Head:        segmentHead,
			Base:        targetHead,
			Tag:         "recover-submit",
			RequestedBy: "dynamic-test",
		})
		if submitted.SegmentID <= 0 || submitted.State != "accepted" || submitted.Position != 1 {
			t.Fatalf("recovered submit = %+v, want accepted segment at position 1", submitted)
		}
		l3ptRequireTargetRecovered(t, h, target, targetHead)
	})

	t.Run("watch", func(t *testing.T) {
		h := startRecoveryHarness(t)
		target := "integ/recover-watch"
		worktree, head := l3ptRecoveryWorktree(t, h, target)
		l3ptInvalidateTargetBranch(t, h, target, head)
		worktree.Push(target)

		watch := l3ptOpenWatch(t, h, target, "dynamic-recover-watch")
		ready := l3ptReadReady(t, watch, target, "dynamic-recover-watch")
		watch.close()
		if ready.Cursor < 0 {
			t.Fatalf("recovered watch ready cursor = %d, want non-negative", ready.Cursor)
		}
		l3ptRequireTargetRecovered(t, h, target, head)
	})
}
