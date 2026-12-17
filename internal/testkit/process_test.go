package testkit

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit/portalloc"
)

// TestTestkitHelperProcess acts as a controllable child process for RunCLI and L3 stop tests.
func TestTestkitHelperProcess(t *testing.T) {
	mode := os.Getenv("TESTKIT_HELPER_MODE")
	if mode == "" {
		return
	}
	switch mode {
	case "exit":
		code, _ := strconv.Atoi(os.Getenv("TESTKIT_HELPER_CODE"))
		_, _ = os.Stdout.WriteString(os.Getenv("TESTKIT_HELPER_STDOUT"))
		_, _ = os.Stderr.WriteString(os.Getenv("TESTKIT_HELPER_STDERR"))
		os.Exit(code)
	case "env":
		dir, _ := os.Getwd()
		_, _ = fmt.Fprintf(os.Stdout, "value=%s\ndir=%s\n", os.Getenv("TESTKIT_HELPER_VALUE"), dir)
		os.Exit(0)
	case "block":
		_, _ = os.Stdout.WriteString("started-stdout\n")
		_, _ = os.Stderr.WriteString("started-stderr\n")
		time.Sleep(time.Hour)
		os.Exit(0)
	case "ignore-term":
		signal.Ignore(syscall.SIGTERM)
		_, _ = os.Stderr.WriteString("helper-ready\n")
		time.Sleep(time.Hour)
		os.Exit(0)
	case "hold-stop":
		terms := make(chan os.Signal, 1)
		signal.Notify(terms, syscall.SIGTERM)
		_, _ = os.Stderr.WriteString("helper-ready\n")
		<-terms
		_, _ = os.Stderr.WriteString("stop-started\n")
		releaseFile := os.Getenv("TESTKIT_HELPER_RELEASE_FILE")
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(releaseFile); err == nil {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		os.Exit(0)
	case "reserve-port":
		port, err := strconv.Atoi(os.Getenv("TESTKIT_HELPER_PORT"))
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "invalid helper port: %v\n", err)
			os.Exit(2)
		}
		reservation, err := portalloc.ReserveOn(port)
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "reserve-error: %v\n", err)
			os.Exit(1)
		}
		_ = reservation.Close()
		_, _ = os.Stdout.WriteString("reserved\n")
		os.Exit(0)
	default:
		os.Exit(2)
	}
}

func runCLIHelperEnv(mode string, extra ...string) []string {
	env := []string{"TESTKIT_HELPER_MODE=" + mode}
	return append(env, extra...)
}

// TestBuildBinary checks the cached executable lives in a temporary directory outside the repository and runs.
func TestBuildBinary(t *testing.T) {
	root, err := locateModuleRoot()
	if err != nil {
		t.Fatalf("locateModuleRoot() error = %v", err)
	}
	first := BuildBinary(t)
	second := BuildBinary(t)
	if first != second {
		t.Fatalf("BuildBinary not cached: first %q, second %q", first, second)
	}
	info, err := os.Stat(first)
	if err != nil {
		t.Fatalf("stat built binary: %v", err)
	}
	if info.IsDir() {
		t.Fatalf("built binary %q is a directory", first)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("built binary mode = %o, want executable", info.Mode().Perm())
	}
	if rel, relErr := filepath.Rel(root, first); relErr == nil && !strings.HasPrefix(rel, "..") {
		t.Fatalf("built binary %q is inside module root %q", first, root)
	}
	tempRoot, err := filepath.Abs(os.TempDir())
	if err != nil {
		t.Fatalf("resolve temp root: %v", err)
	}
	binaryAbs, err := filepath.Abs(first)
	if err != nil {
		t.Fatalf("resolve binary path: %v", err)
	}
	if rel, relErr := filepath.Rel(tempRoot, binaryAbs); relErr != nil || strings.HasPrefix(rel, "..") {
		t.Fatalf("built binary %q is not under temp directory %q", first, tempRoot)
	}
	stdout, stderr, code, runErr := RunCLI(context.Background(), first, root, nil, "version")
	if runErr != nil {
		t.Fatalf("RunCLI version error = %v", runErr)
	}
	if code != 0 {
		t.Fatalf("version exit code = %d, want 0 (stderr: %q)", code, stderr)
	}
	if !strings.HasPrefix(stdout, "merge-train ") {
		t.Fatalf("version stdout = %q, want merge-train version", stdout)
	}
	if stderr != "" {
		t.Fatalf("version stderr = %q, want empty", stderr)
	}
}

// TestRunCLI checks exit codes, output capture, isolated environment, cancellation and start failures.
func TestRunCLI(t *testing.T) {
	t.Run("exit code and streams", func(t *testing.T) {
		env := runCLIHelperEnv("exit",
			"TESTKIT_HELPER_CODE=7",
			"TESTKIT_HELPER_STDOUT=hello-stdout\n",
			"TESTKIT_HELPER_STDERR=hello-stderr\n",
		)
		stdout, stderr, code, err := RunCLI(context.Background(), os.Args[0], t.TempDir(), env, "-test.run=^TestTestkitHelperProcess$")
		if err != nil {
			t.Fatalf("RunCLI error = %v", err)
		}
		if code != 7 {
			t.Fatalf("exit code = %d, want 7", code)
		}
		if stdout != "hello-stdout\n" {
			t.Fatalf("stdout = %q, want %q", stdout, "hello-stdout\n")
		}
		if stderr != "hello-stderr\n" {
			t.Fatalf("stderr = %q, want %q", stderr, "hello-stderr\n")
		}
	})

	t.Run("directory and environment", func(t *testing.T) {
		dir := t.TempDir()
		env := runCLIHelperEnv("env",
			"TESTKIT_HELPER_VALUE=isolated-value",
			"HOME="+dir,
		)
		stdout, stderr, code, err := RunCLI(context.Background(), os.Args[0], dir, env, "-test.run=^TestTestkitHelperProcess$")
		if err != nil {
			t.Fatalf("RunCLI error = %v", err)
		}
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr: %q)", code, stderr)
		}
		if stderr != "" {
			t.Fatalf("stderr = %q, want empty", stderr)
		}
		wantDir, err := filepath.Abs(dir)
		if err != nil {
			t.Fatalf("resolve dir: %v", err)
		}
		want := fmt.Sprintf("value=isolated-value\ndir=%s\n", wantDir)
		if stdout != want {
			t.Fatalf("stdout = %q, want %q", stdout, want)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		started := time.Now()
		stdout, stderr, code, err := RunCLI(ctx, os.Args[0], t.TempDir(), runCLIHelperEnv("block"), "-test.run=^TestTestkitHelperProcess$")
		elapsed := time.Since(started)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RunCLI error = %v, want deadline exceeded", err)
		}
		if code != -1 {
			t.Fatalf("timeout exit code = %d, want -1", code)
		}
		if elapsed > 5*time.Second {
			t.Fatalf("RunCLI timeout took %s, want bounded", elapsed)
		}
		if !strings.Contains(stdout, "started-stdout") {
			t.Fatalf("timeout stdout = %q, want partial output", stdout)
		}
		if !strings.Contains(stderr, "started-stderr") {
			t.Fatalf("timeout stderr = %q, want partial output", stderr)
		}
	})

	t.Run("cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			time.Sleep(100 * time.Millisecond)
			cancel()
		}()
		started := time.Now()
		_, _, code, err := RunCLI(ctx, os.Args[0], t.TempDir(), runCLIHelperEnv("block"), "-test.run=^TestTestkitHelperProcess$")
		elapsed := time.Since(started)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("RunCLI error = %v, want canceled", err)
		}
		if code != -1 {
			t.Fatalf("canceled exit code = %d, want -1", code)
		}
		if elapsed > 5*time.Second {
			t.Fatalf("RunCLI cancel took %s, want bounded", elapsed)
		}
	})

	t.Run("start failure", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "missing-binary")
		stdout, stderr, code, err := RunCLI(context.Background(), missing, t.TempDir(), []string{"HOME=" + t.TempDir()}, "version")
		if err == nil {
			t.Fatal("RunCLI missing binary error = nil, want error")
		}
		if code != -1 {
			t.Fatalf("start failure exit code = %d, want -1", code)
		}
		if stdout != "" || stderr != "" {
			t.Fatalf("start failure output = (%q, %q), want empty", stdout, stderr)
		}
		if !strings.Contains(err.Error(), missing) {
			t.Fatalf("start failure error = %v, want binary path %q", err, missing)
		}
	})

	t.Run("nil context", func(t *testing.T) {
		env := runCLIHelperEnv("exit", "TESTKIT_HELPER_CODE=3")
		_, _, code, err := RunCLI(nil, os.Args[0], t.TempDir(), env, "-test.run=^TestTestkitHelperProcess$")
		if err != nil {
			t.Fatalf("RunCLI nil context error = %v", err)
		}
		if code != 3 {
			t.Fatalf("nil context exit code = %d, want 3", code)
		}
	})
}
