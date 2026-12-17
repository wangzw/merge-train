package host

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/wangzw/merge-train/internal/problem"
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
	if identifier == "config-error" {
		var configErr *problem.ConfigError
		if errors.As(err, &configErr) {
			reportConfigError(stderr, err, configErr)
			return exitCode
		}
	}
	if strings.HasPrefix(err.Error(), identifier+": ") {
		_, _ = fmt.Fprintln(stderr, err)
	} else {
		_, _ = fmt.Fprintf(stderr, "%s: %v\n", identifier, err)
	}
	return exitCode
}

func reportConfigError(stderr io.Writer, err error, configErr *problem.ConfigError) {
	branches, found := configErrorBranches(err)
	if !found {
		branches = []error{configErr}
	}
	for _, branch := range branches {
		_, _ = fmt.Fprintln(stderr, branch)
	}
}

func configErrorBranches(err error) ([]error, bool) {
	if err == nil {
		return nil, false
	}
	if configErr, ok := err.(*problem.ConfigError); ok {
		return []error{configErr}, true
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var children []error
		for _, child := range joined.Unwrap() {
			if child != nil {
				children = append(children, child)
			}
		}
		if !isErrorJoin(err, children) {
			var configErr *problem.ConfigError
			if errors.As(err, &configErr) {
				return []error{err}, true
			}
			return nil, false
		}
		var branches []error
		found := false
		for _, child := range children {
			childBranches, childFound := configErrorBranches(child)
			if childFound {
				branches = append(branches, childBranches...)
				found = true
			} else {
				branches = append(branches, child)
			}
		}
		return branches, found
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		if child := wrapped.Unwrap(); child != nil {
			return configErrorBranches(child)
		}
	}
	return nil, false
}

// fmt.Errorf with multiple %w also implements Unwrap() []error, so only an error whose text is errors.Join's newline join of its children is split.
func isErrorJoin(err error, children []error) bool {
	if len(children) == 0 {
		return false
	}
	texts := make([]string, len(children))
	for i, child := range children {
		texts[i] = child.Error()
	}
	return err.Error() == strings.Join(texts, "\n")
}
