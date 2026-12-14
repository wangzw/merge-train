package testkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

var binaryBuildCache = struct {
	sync.Mutex
	paths map[string]string
}{paths: map[string]string{}}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// BuildBinary builds ./cmd/merge-train once per module root, caches the
// executable in a temporary directory outside the repository and returns its path.
func BuildBinary(t testing.TB) string {
	t.Helper()
	root, err := locateModuleRoot()
	if err != nil {
		t.Fatalf("testkit: %v", err)
	}
	binary, err := cachedBuildBinary(root)
	if err != nil {
		t.Fatalf("testkit: building merge-train binary: %v", err)
	}
	return binary
}

func cachedBuildBinary(root string) (string, error) {
	binaryBuildCache.Lock()
	defer binaryBuildCache.Unlock()
	if path, ok := binaryBuildCache.paths[root]; ok {
		return path, nil
	}
	goBinary, err := findGoBinary()
	if err != nil {
		return "", err
	}
	buildDir, err := os.MkdirTemp("", "merge-train-testkit-build-*")
	if err != nil {
		return "", fmt.Errorf("creating build directory: %w", err)
	}
	binary := filepath.Join(buildDir, "merge-train")
	command := exec.Command(goBinary, "build", "-o", binary, "./cmd/merge-train")
	command.Dir = root
	command.Env = os.Environ()
	output, err := command.CombinedOutput()
	if err != nil {
		if text := strings.TrimSpace(string(output)); text != "" {
			return "", fmt.Errorf("%w\n%s", err, text)
		}
		return "", err
	}
	binaryBuildCache.paths[root] = binary
	return binary, nil
}

func findGoBinary() (string, error) {
	if path, err := exec.LookPath("go"); err == nil {
		return path, nil
	}
	if goroot := runtime.GOROOT(); goroot != "" {
		candidate := filepath.Join(goroot, "bin", "go")
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate, nil
		}
	}
	return "", errors.New("go executable not found in PATH or GOROOT")
}

func locateModuleRoot() (string, error) {
	var starts []string
	if _, file, _, ok := runtime.Caller(0); ok && file != "" {
		starts = append(starts, filepath.Dir(file))
	}
	if wd, err := os.Getwd(); err == nil {
		starts = append(starts, wd)
	}
	for _, start := range starts {
		dir := start
		for i := 0; i < 16; i++ {
			if info, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil && !info.IsDir() {
				return dir, nil
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	return "", errors.New("locating module root: go.mod not found")
}

// RunCLI runs binary with args in dir using env and returns captured stdout,
// stderr and the process exit code. A process that starts and exits reports its
// exit code with a nil error; start failures and context cancellation return an error.
func RunCLI(ctx context.Context, binary, dir string, env []string, args ...string) (stdout, stderr string, code int, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	command := exec.CommandContext(ctx, binary, args...)
	command.Dir = dir
	if env != nil {
		command.Env = make([]string, len(env))
		copy(command.Env, env)
	}
	command.WaitDelay = 2 * time.Second
	var stdoutBuf, stderrBuf lockedBuffer
	command.Stdout = &stdoutBuf
	command.Stderr = &stderrBuf
	runErr := command.Run()
	stdout = stdoutBuf.String()
	stderr = stderrBuf.String()
	if runErr == nil {
		return stdout, stderr, 0, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return stdout, stderr, -1, fmt.Errorf("testkit: running %s: %w", binary, ctxErr)
	}
	var exitErr *exec.ExitError
	if errors.As(runErr, &exitErr) && exitErr.ExitCode() >= 0 {
		return stdout, stderr, exitErr.ExitCode(), nil
	}
	return stdout, stderr, -1, fmt.Errorf("testkit: running %s: %w", binary, runErr)
}
