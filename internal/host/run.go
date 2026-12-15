package host

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
)

const usageExitCode = 2

type mainDeps struct {
	getwd      func() (string, error)
	chdir      func(string) error
	getenv     func(string) string
	homeDir    func() (string, error)
	signals    func() (<-chan os.Signal, func())
	exit       func(int)
	systemInfo func() (setupSystemInfo, error)
}

// Main executes the host command tree with args and returns the process exit code.
// It writes command output to stdout and usage or identified error text to stderr.
func Main(args []string, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	return runMain(args, stdout, stderr, defaultMainDeps())
}

func defaultMainDeps() mainDeps {
	return mainDeps{
		getwd:      os.Getwd,
		chdir:      os.Chdir,
		getenv:     os.Getenv,
		homeDir:    os.UserHomeDir,
		signals:    mainSignalChannel,
		exit:       os.Exit,
		systemInfo: currentSetupSystemInfo,
	}
}

func mainSignalChannel() (<-chan os.Signal, func()) {
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	return signals, func() {
		signal.Stop(signals)
		close(signals)
	}
}

func currentSetupSystemInfo() (setupSystemInfo, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return setupSystemInfo{}, fmt.Errorf("resolve home directory: %w", err)
	}
	executable, err := os.Executable()
	if err != nil {
		return setupSystemInfo{}, fmt.Errorf("resolve executable path: %w", err)
	}
	absolute, err := filepath.Abs(executable)
	if err != nil {
		return setupSystemInfo{}, fmt.Errorf("resolve executable path: %w", err)
	}
	return setupSystemInfo{
		HomeDir:    home,
		GOOS:       runtime.GOOS,
		Executable: filepath.Clean(absolute),
		UID:        os.Getuid(),
	}, nil
}

func runMain(args []string, stdout, stderr io.Writer, deps mainDeps) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if err := validateHostCommandLine(args); err != nil {
		_, _ = fmt.Fprintln(stderr, "Error:", err)
		return usageExitCode
	}
	args = normalizeHostCommandArgs(args)
	app, state := newHostCommandApp(deps, stdout)
	app.WithArgs(args...).WithStreams(stdout, stderr)
	err := app.Execute(context.Background())
	if state.hostErr != nil {
		return reportError(stderr, state.hostErr)
	}
	if err != nil {
		return usageExitCode
	}
	return 0
}

func reportError(stderr io.Writer, err error) int {
	identifier, exitCode := classifyError(err)
	if identifier == "" {
		identifier = "startup-failed"
		exitCode = 1
	}
	if strings.HasPrefix(err.Error(), identifier+": ") {
		_, _ = fmt.Fprintln(stderr, err)
	} else {
		_, _ = fmt.Fprintf(stderr, "%s: %v\n", identifier, err)
	}
	return exitCode
}
