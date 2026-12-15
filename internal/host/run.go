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

// Main parses args, runs the selected command, and returns the process exit code.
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
	cmd, err := parseCommand(args)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return usageExitCode
	}
	if cmd.Kind == commandHelp {
		if err := printHelp(stdout, cmd.HelpTopic); err != nil {
			return reportError(stderr, fmt.Errorf("write help: %w", err))
		}
		return 0
	}
	if cmd.Kind == commandVersion {
		if err := printVersion(stdout); err != nil {
			return reportError(stderr, fmt.Errorf("write version: %w", err))
		}
		return 0
	}

	getwd := deps.getwd
	if getwd == nil {
		getwd = os.Getwd
	}
	cwd, cwdErr := getwd()
	if cwdErr != nil {
		cwd = ""
	}
	root, err := resolveProjectRoot(cmd.Project, cwd)
	if err != nil {
		return reportError(stderr, err)
	}

	getenv := deps.getenv
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	paths := newRuntimePaths(root, resolveConfigPath(root, cmd.Config, getenv("MERGE_TRAIN_CONFIG")))
	homeDir := deps.homeDir
	if homeDir == nil {
		homeDir = os.UserHomeDir
	}
	home, homeErr := homeDir()
	if homeErr != nil {
		home = getenv("HOME")
	}
	globalPath := resolveGlobalConfigPath(getenv, cwd, home, getenv("XDG_CONFIG_HOME"))

	chdir := deps.chdir
	if chdir == nil {
		chdir = os.Chdir
	}
	if err := chdir(root); err != nil {
		return reportError(stderr, fmt.Errorf("change working directory to %s: %w", root, err))
	}

	signalsFn := deps.signals
	if signalsFn == nil {
		signalsFn = func() (<-chan os.Signal, func()) { return nil, nil }
	}
	signals, stopSignals := signalsFn()
	if stopSignals != nil {
		defer stopSignals()
	}
	exit := deps.exit
	if exit == nil {
		exit = os.Exit
	}
	ctx := signalContext(context.Background(), signals, exit)

	switch cmd.Kind {
	case commandSetup:
		systemInfo := deps.systemInfo
		if systemInfo == nil {
			systemInfo = currentSetupSystemInfo
		}
		info, err := systemInfo()
		if err != nil {
			return reportError(stderr, err)
		}
		if err := runSetup(ctx, cmd, paths, globalPath, info, stdout); err != nil {
			return reportError(stderr, err)
		}
	case commandMigrate:
		if err := runMigrate(ctx, cmd, paths); err != nil {
			return reportError(stderr, err)
		}
	case commandServe:
		if err := runServe(ctx, cmd, paths); err != nil {
			return reportError(stderr, err)
		}
	default:
		return reportError(stderr, fmt.Errorf("unknown command %q", cmd.Kind))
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
