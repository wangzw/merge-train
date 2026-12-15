package host

import (
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	speedconfig "github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
)

type hostActionState struct {
	hostErr error
}

func (s *hostActionState) record(err error) {
	if err != nil && s.hostErr == nil {
		s.hostErr = err
	}
}

func newHostCommandApp(deps mainDeps, stdout io.Writer) (*speedconfig.App, *hostActionState) {
	state := &hostActionState{}
	app := speedconfig.NewApp(newHostCommandRegistry())
	addHostCommands(hostCommandRoot(app),
		state.serve(deps),
		state.migrate(deps),
		state.setup(deps, stdout),
		state.version(stdout),
	)
	return app, state
}

func newHostCommandRegistry() *core.Registry {
	registry := core.New()
	registry.Register(speedconfig.Module())
	registry.Register(commandHostModule())
	return registry
}

func hostCommandRoot(app *speedconfig.App) *speedconfig.Command {
	root := app.Root()
	root.Include(hostModuleName)
	return root
}

func addHostCommands(root *speedconfig.Command, serve, migrate, setup, version speedconfig.ClientAction) {
	root.Sub("serve").Client(serveClientSpec(), serve)
	root.Sub("migrate").Client(migrateClientSpec(), migrate)
	root.Sub("setup").Client(setupClientSpec(), setup)
	root.Sub("version").Client(versionClientSpec(), version)
}

func validateHostCommandLine(args []string) error {
	command, index, afterTerminator := findHostCommand(args)
	if afterTerminator {
		return fmt.Errorf("unknown command %q", command)
	}
	switch {
	case command == "":
		return nil
	case isHostCommandVerb(command):
		return nil
	case command == "help" || command == "completion":
		positionals, complete := collectSubcommandPositionals(args[index+1:])
		if !complete {
			return nil
		}
		return validateSubcommandPositionals(command, positionals)
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

// normalizeHostCommandArgs drops an option terminator before a completion shell so the command tree selects the shell subcommand.
func normalizeHostCommandArgs(args []string) []string {
	command, index, afterTerminator := findHostCommand(args)
	if afterTerminator || command != "completion" {
		return args
	}
	rest := args[index+1:]
	for i := 0; i < len(rest); i++ {
		arg := rest[i]
		switch {
		case arg == "--":
			normalized := make([]string, 0, len(args)-1)
			normalized = append(normalized, args[:index+1]...)
			normalized = append(normalized, rest[:i]...)
			normalized = append(normalized, rest[i+1:]...)
			return normalized
		case isHostHelpFlag(arg):
			continue
		case arg == "--project" || arg == "--config":
			if i+1 >= len(rest) {
				return args
			}
			i++
		case strings.HasPrefix(arg, "--project=") || strings.HasPrefix(arg, "--config="):
			continue
		default:
			return args
		}
	}
	return args
}

// isHostHelpFlag reports whether arg is the boolean help flag in a form pflag accepts: --help or -h,
// optionally with =BOOL whose value strconv.ParseBool accepts. pflag parses a short flag cluster one
// shorthand at a time, so repeated h shorthands are all the help flag and an attached =BOOL belongs
// to the last one. A bare help flag carries pflag's true default.
func isHostHelpFlag(arg string) bool {
	if strings.HasPrefix(arg, "--") {
		rest := arg[2:]
		if rest == "help" {
			return true
		}
		value, found := strings.CutPrefix(rest, "help=")
		if !found {
			return false
		}
		_, err := strconv.ParseBool(value)
		return err == nil
	}
	if !strings.HasPrefix(arg, "-") {
		return false
	}
	rest := arg[1:]
	if rest == "" {
		return false
	}
	value := "true"
	for len(rest) > 0 {
		if rest[0] != 'h' {
			return false
		}
		if len(rest) > 2 && rest[1] == '=' {
			value = rest[2:]
			rest = ""
			continue
		}
		rest = rest[1:]
	}
	_, err := strconv.ParseBool(value)
	return err == nil
}

func findHostCommand(args []string) (command string, index int, afterTerminator bool) {
	optionsEnded := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if optionsEnded {
			return arg, i, true
		}
		switch {
		case arg == "--":
			optionsEnded = true
		case isHostHelpFlag(arg):
			continue
		case arg == "--project" || arg == "--config":
			if i+1 >= len(args) {
				return "", 0, false
			}
			i++
		case strings.HasPrefix(arg, "--project=") || strings.HasPrefix(arg, "--config="):
			continue
		case strings.HasPrefix(arg, "-"):
			return "", 0, false
		default:
			return arg, i, false
		}
	}
	return "", 0, false
}

func collectSubcommandPositionals(args []string) ([]string, bool) {
	var positionals []string
	optionsEnded := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if optionsEnded {
			positionals = append(positionals, arg)
			continue
		}
		switch {
		case arg == "--":
			optionsEnded = true
		case isHostHelpFlag(arg):
			continue
		case arg == "--project" || arg == "--config":
			if i+1 >= len(args) {
				return nil, false
			}
			i++
		case strings.HasPrefix(arg, "--project=") || strings.HasPrefix(arg, "--config="):
			continue
		case strings.HasPrefix(arg, "-"):
			return nil, false
		default:
			positionals = append(positionals, arg)
		}
	}
	return positionals, true
}

func validateSubcommandPositionals(command string, positionals []string) error {
	if len(positionals) == 0 {
		return nil
	}
	switch command {
	case "help":
		if !isHelpTopic(positionals[0]) {
			return fmt.Errorf("unknown help topic %q", positionals[0])
		}
		if len(positionals) > 1 {
			return fmt.Errorf("unexpected argument %q for help", positionals[1])
		}
	case "completion":
		if !isCompletionShell(positionals[0]) {
			return fmt.Errorf("unknown command %q", positionals[0])
		}
		if len(positionals) > 1 {
			return fmt.Errorf("unexpected argument %q for completion", positionals[1])
		}
	}
	return nil
}

func isHostCommandVerb(command string) bool {
	switch command {
	case "serve", "migrate", "setup", "version":
		return true
	default:
		return false
	}
}

func isHelpTopic(topic string) bool {
	return isHostCommandVerb(topic) || topic == "help" || topic == "completion"
}

func isCompletionShell(shell string) bool {
	switch shell {
	case "bash", "zsh", "fish", "powershell":
		return true
	default:
		return false
	}
}

func (s *hostActionState) serve(deps mainDeps) speedconfig.ClientAction {
	return func(ctx context.Context, in speedconfig.Invocation) error {
		var params cliParams
		if err := in.Decode(&params); err != nil {
			return err
		}
		if err := validateCLIParams(params); err != nil {
			return err
		}
		project, config := params.values()
		paths, _, err := prepareHostRuntime(project, config, deps)
		if err != nil {
			s.record(err)
			return nil
		}
		runCtx, stop := commandSignalContext(ctx, deps)
		if stop != nil {
			defer stop()
		}
		s.record(runServe(runCtx, paths))
		return nil
	}
}

func (s *hostActionState) migrate(deps mainDeps) speedconfig.ClientAction {
	return func(ctx context.Context, in speedconfig.Invocation) error {
		var params cliParams
		if err := in.Decode(&params); err != nil {
			return err
		}
		if err := validateCLIParams(params); err != nil {
			return err
		}
		project, config := params.values()
		paths, _, err := prepareHostRuntime(project, config, deps)
		if err != nil {
			s.record(err)
			return nil
		}
		runCtx, stop := commandSignalContext(ctx, deps)
		if stop != nil {
			defer stop()
		}
		s.record(runMigrate(runCtx, paths))
		return nil
	}
}

func (s *hostActionState) setup(deps mainDeps, stdout io.Writer) speedconfig.ClientAction {
	return func(ctx context.Context, in speedconfig.Invocation) error {
		var params setupParams
		if err := in.Decode(&params); err != nil {
			return err
		}
		opts, err := params.options()
		if err != nil {
			return err
		}
		project, config := params.cli().values()
		paths, globalPath, err := prepareHostRuntime(project, config, deps)
		if err != nil {
			s.record(err)
			return nil
		}
		runCtx, stop := commandSignalContext(ctx, deps)
		if stop != nil {
			defer stop()
		}
		systemInfo := deps.systemInfo
		if systemInfo == nil {
			systemInfo = currentSetupSystemInfo
		}
		info, err := systemInfo()
		if err != nil {
			s.record(err)
			return nil
		}
		s.record(runSetup(runCtx, opts, paths, globalPath, info, stdout))
		return nil
	}
}

func (s *hostActionState) version(stdout io.Writer) speedconfig.ClientAction {
	return func(_ context.Context, in speedconfig.Invocation) error {
		var params cliParams
		if err := in.Decode(&params); err != nil {
			return err
		}
		if err := validateCLIParams(params); err != nil {
			return err
		}
		s.record(printVersion(stdout))
		return nil
	}
}

func prepareHostRuntime(project, config string, deps mainDeps) (runtimePaths, string, error) {
	getwd := deps.getwd
	if getwd == nil {
		getwd = os.Getwd
	}
	cwd, cwdErr := getwd()
	if cwdErr != nil {
		cwd = ""
	}
	root, err := resolveProjectRoot(project, cwd)
	if err != nil {
		return runtimePaths{}, "", err
	}
	getenv := deps.getenv
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	paths := newRuntimePaths(root, resolveConfigPath(root, config, getenv("MERGE_TRAIN_CONFIG")))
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
		return runtimePaths{}, "", fmt.Errorf("change working directory to %s: %w", root, err)
	}
	return paths, globalPath, nil
}

func commandSignalContext(parent context.Context, deps mainDeps) (context.Context, func()) {
	if parent == nil {
		parent = context.Background()
	}
	signalsFn := deps.signals
	if signalsFn == nil {
		signalsFn = func() (<-chan os.Signal, func()) { return nil, nil }
	}
	signals, stopSignals := signalsFn()
	exit := deps.exit
	if exit == nil {
		exit = os.Exit
	}
	return signalContext(parent, signals, exit), stopSignals
}
