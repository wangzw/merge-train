package host

import (
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/wangzw/merge-train/internal/version"
)

const programName = "merge-train"

type commandKind string

const (
	commandServe   commandKind = "serve"
	commandSetup   commandKind = "setup"
	commandMigrate commandKind = "migrate"
	commandVersion commandKind = "version"
)

type parsedCommand struct {
	Kind    commandKind
	Project string
	Config  string
	Setup   setupOptions
}

type setupOptions struct {
	Port       *int
	Daemon     *string
	MCP        bool
	ClientName *string
	Force      bool
}

func parseCommand(args []string) (parsedCommand, error) {
	var cmd parsedCommand
	var rest []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--project" || strings.HasPrefix(arg, "--project="):
			value, consumed, err := flagValue(args, i, "--project")
			if err != nil {
				return parsedCommand{}, err
			}
			cmd.Project = value
			i += consumed
		case arg == "--config" || strings.HasPrefix(arg, "--config="):
			value, consumed, err := flagValue(args, i, "--config")
			if err != nil {
				return parsedCommand{}, err
			}
			cmd.Config = value
			i += consumed
		default:
			rest = append(rest, arg)
		}
	}
	if len(rest) == 0 {
		return parsedCommand{}, fmt.Errorf("missing command: expected serve, setup, migrate or version")
	}
	cmd.Kind = commandKind(rest[0])
	switch cmd.Kind {
	case commandServe, commandSetup, commandMigrate, commandVersion:
	default:
		return parsedCommand{}, fmt.Errorf("unknown command %q", rest[0])
	}
	if cmd.Kind == commandSetup {
		cmd.Setup.MCP = true
		if err := parseSetupFlags(rest[1:], &cmd.Setup); err != nil {
			return parsedCommand{}, err
		}
		return cmd, nil
	}
	if err := rejectNonSetupArgs(string(cmd.Kind), rest[1:]); err != nil {
		return parsedCommand{}, err
	}
	return cmd, nil
}

func parseSetupFlags(args []string, opts *setupOptions) error {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--force":
			opts.Force = true
		case strings.HasPrefix(arg, "--force="):
			value := strings.TrimPrefix(arg, "--force=")
			parsed, err := strconv.ParseBool(value)
			if err != nil {
				return fmt.Errorf("invalid --force value %q: must be true or false", value)
			}
			opts.Force = parsed
		case arg == "--mcp" || strings.HasPrefix(arg, "--mcp="):
			value, consumed, err := flagValue(args, i, "--mcp")
			if err != nil {
				return err
			}
			parsed, err := strconv.ParseBool(value)
			if err != nil {
				return fmt.Errorf("invalid --mcp value %q: must be true or false", value)
			}
			opts.MCP = parsed
			i += consumed
		case arg == "--port" || strings.HasPrefix(arg, "--port="):
			value, consumed, err := flagValue(args, i, "--port")
			if err != nil {
				return err
			}
			port, err := strconv.Atoi(value)
			if err != nil || port < 1 || port > 65535 {
				return fmt.Errorf("invalid --port value %q: must be an integer between 1 and 65535", value)
			}
			opts.Port = &port
			i += consumed
		case arg == "--daemon" || strings.HasPrefix(arg, "--daemon="):
			value, consumed, err := flagValue(args, i, "--daemon")
			if err != nil {
				return err
			}
			opts.Daemon = &value
			i += consumed
		case arg == "--client-name" || strings.HasPrefix(arg, "--client-name="):
			value, consumed, err := flagValue(args, i, "--client-name")
			if err != nil {
				return err
			}
			opts.ClientName = &value
			i += consumed
		case strings.HasPrefix(arg, "-"):
			return fmt.Errorf("unknown flag %q for setup", arg)
		default:
			return fmt.Errorf("unexpected argument %q for setup", arg)
		}
	}
	return nil
}

func rejectNonSetupArgs(command string, args []string) error {
	if len(args) == 0 {
		return nil
	}
	arg := args[0]
	if strings.HasPrefix(arg, "-") {
		if isSetupFlag(arg) {
			return fmt.Errorf("flag %q is only valid for setup", flagName(arg))
		}
		return fmt.Errorf("unknown flag %q for %s", arg, command)
	}
	return fmt.Errorf("unexpected argument %q for %s", arg, command)
}

func flagValue(args []string, index int, name string) (string, int, error) {
	arg := args[index]
	if strings.HasPrefix(arg, name+"=") {
		value := strings.TrimPrefix(arg, name+"=")
		if value == "" {
			return "", 0, fmt.Errorf("flag %s requires a non-empty value", name)
		}
		return value, 0, nil
	}
	if index+1 >= len(args) {
		return "", 0, fmt.Errorf("flag %s requires a value", name)
	}
	value := args[index+1]
	if value == "" || strings.HasPrefix(value, "--") {
		return "", 0, fmt.Errorf("flag %s requires a value", name)
	}
	return value, 1, nil
}

func isSetupFlag(arg string) bool {
	return hasFlagName(arg, "--port") ||
		hasFlagName(arg, "--daemon") ||
		hasFlagName(arg, "--mcp") ||
		hasFlagName(arg, "--client-name") ||
		hasFlagName(arg, "--force")
}

func flagName(arg string) string {
	if index := strings.IndexByte(arg, '='); index >= 0 {
		return arg[:index]
	}
	return arg
}

func hasFlagName(arg, name string) bool {
	return arg == name || strings.HasPrefix(arg, name+"=")
}

func versionLine() string {
	return programName + " " + version.Version
}

func printVersion(stdout io.Writer) error {
	_, err := fmt.Fprintln(stdout, versionLine())
	return err
}
