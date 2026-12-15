package host

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	speedconfig "github.com/vislake/speed/pkg/config"

	"github.com/wangzw/merge-train/internal/version"
)

func cliIntPtr(value int) *int { return &value }

func cliStringPtr(value string) *string { return &value }

func cliAssertUsageError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil, want a usage error")
	}
	var identified interface{ identifier() string }
	if errors.As(err, &identified) {
		t.Fatalf("usage error %q carries identifier %q", err, identified.identifier())
	}
}

type commandProbe struct {
	Verb  string
	CLI   cliParams
	Setup setupParams
}

func probeCommandApp(probe *commandProbe) *speedconfig.App {
	app := speedconfig.NewApp(newHostCommandRegistry())
	root := hostCommandRoot(app)
	cliAction := func(verb string) speedconfig.ClientAction {
		return func(_ context.Context, in speedconfig.Invocation) error {
			var params cliParams
			if err := in.Decode(&params); err != nil {
				return err
			}
			probe.Verb = verb
			probe.CLI = params
			return nil
		}
	}
	setupAction := func(_ context.Context, in speedconfig.Invocation) error {
		var params setupParams
		if err := in.Decode(&params); err != nil {
			return err
		}
		probe.Verb = "setup"
		probe.Setup = params
		return nil
	}
	addHostCommands(root, cliAction("serve"), cliAction("migrate"), setupAction, cliAction("version"))
	return app
}

func runCommandProbe(t *testing.T, args []string) (commandProbe, string, string, error) {
	t.Helper()
	var probe commandProbe
	var stdout, stderr strings.Builder
	app := probeCommandApp(&probe)
	app.WithArgs(args...).WithStreams(&stdout, &stderr)
	err := app.Execute(context.Background())
	return probe, stdout.String(), stderr.String(), err
}

// TestCommandHostFlagsDecodeBeforeAndAfterVerb checks the host root flag and the per-verb flags decode the same values in either position.
func TestCommandHostFlagsDecodeBeforeAndAfterVerb(t *testing.T) {
	cases := []struct {
		name        string
		args        []string
		wantVerb    string
		wantProject string
		wantConfig  string
	}{
		{name: "serve without flags", args: []string{"serve"}, wantVerb: "serve"},
		{name: "project before verb", args: []string{"--project", "/work/demo", "serve"}, wantVerb: "serve", wantProject: "/work/demo"},
		{name: "project after verb", args: []string{"serve", "--project", "/work/demo"}, wantVerb: "serve", wantProject: "/work/demo"},
		{name: "project equals before verb", args: []string{"--project=/work/demo", "migrate"}, wantVerb: "migrate", wantProject: "/work/demo"},
		{name: "config before and project after", args: []string{"--config", "conf/dev.yaml", "migrate", "--project", "/work/demo"}, wantVerb: "migrate", wantProject: "/work/demo", wantConfig: "conf/dev.yaml"},
		{name: "config equals before verb", args: []string{"--config=one.yaml", "serve"}, wantVerb: "serve", wantConfig: "one.yaml"},
		{name: "later host flag wins", args: []string{"--project", "/first", "serve", "--project", "/second", "--config=one.yaml", "--config", "two.yaml"}, wantVerb: "serve", wantProject: "/second", wantConfig: "two.yaml"},
		{name: "version accepts flags before and after", args: []string{"--project", "/does/not/exist", "version", "--config", "missing.yaml"}, wantVerb: "version", wantProject: "/does/not/exist", wantConfig: "missing.yaml"},
		{name: "version flags after verb", args: []string{"version", "--project=/x", "--config=/y"}, wantVerb: "version", wantProject: "/x", wantConfig: "/y"},
		{name: "migrate config after verb", args: []string{"migrate", "--config", "alt.yaml"}, wantVerb: "migrate", wantConfig: "alt.yaml"},
		{name: "option terminator after verb", args: []string{"serve", "--"}, wantVerb: "serve"},
		{name: "host flag before verb and option terminator after", args: []string{"--project", "/work/demo", "migrate", "--"}, wantVerb: "migrate", wantProject: "/work/demo"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			probe, stdout, stderr, err := runCommandProbe(t, tc.args)
			if err != nil {
				t.Fatalf("Execute(%q) returned error: %v", tc.args, err)
			}
			if stdout != "" || stderr != "" {
				t.Errorf("success wrote stdout %q, stderr %q", stdout, stderr)
			}
			if probe.Verb != tc.wantVerb {
				t.Errorf("verb = %q, want %q", probe.Verb, tc.wantVerb)
			}
			project, config := probe.CLI.values()
			if project != tc.wantProject || config != tc.wantConfig {
				t.Errorf("decoded project/config = %q/%q, want %q/%q", project, config, tc.wantProject, tc.wantConfig)
			}
		})
	}
}

// TestCommandSetupFlagsDecode checks setup options, defaults and both flag value forms decode into the expected options.
func TestCommandSetupFlagsDecode(t *testing.T) {
	cases := []struct {
		name        string
		args        []string
		wantProject string
		wantConfig  string
		want        setupOptions
	}{
		{
			name: "defaults",
			args: []string{"setup"},
			want: setupOptions{MCP: true},
		},
		{
			name: "all flags separated",
			args: []string{"setup", "--port", "41731", "--daemon", "systemd", "--mcp", "false", "--client-name", "merge-train-dev", "--force"},
			want: setupOptions{
				Port:       cliIntPtr(41731),
				Daemon:     cliStringPtr("systemd"),
				MCP:        false,
				ClientName: cliStringPtr("merge-train-dev"),
				Force:      true,
			},
		},
		{
			name:        "all flags with equals",
			args:        []string{"setup", "--project=/work/demo", "--config=/work/demo/custom.yaml", "--port=65535", "--daemon=auto", "--mcp=true", "--client-name=dev", "--force=false"},
			wantProject: "/work/demo",
			wantConfig:  "/work/demo/custom.yaml",
			want: setupOptions{
				Port:       cliIntPtr(65535),
				Daemon:     cliStringPtr("auto"),
				MCP:        true,
				ClientName: cliStringPtr("dev"),
			},
		},
		{
			name: "port lower boundary",
			args: []string{"setup", "--port", "1", "--mcp=false", "--force"},
			want: setupOptions{
				Port:  cliIntPtr(1),
				MCP:   false,
				Force: true,
			},
		},
		{
			name: "later setup flag wins",
			args: []string{"setup", "--port", "5000", "--port=5001", "--daemon", "none", "--daemon=launchd", "--mcp=false", "--mcp=true", "--client-name", "one", "--client-name=two"},
			want: setupOptions{
				Port:       cliIntPtr(5001),
				Daemon:     cliStringPtr("launchd"),
				MCP:        true,
				ClientName: cliStringPtr("two"),
			},
		},
		{
			name:        "host flags before and interleaved",
			args:        []string{"--project", "/work/demo", "--config", "base.yaml", "setup", "--port", "5000", "--config", "alt.yaml", "--client-name", "train-dev"},
			wantProject: "/work/demo",
			wantConfig:  "alt.yaml",
			want: setupOptions{
				Port:       cliIntPtr(5000),
				MCP:        true,
				ClientName: cliStringPtr("train-dev"),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			probe, stdout, stderr, err := runCommandProbe(t, tc.args)
			if err != nil {
				t.Fatalf("Execute(%q) returned error: %v", tc.args, err)
			}
			if stdout != "" || stderr != "" {
				t.Errorf("success wrote stdout %q, stderr %q", stdout, stderr)
			}
			if probe.Verb != "setup" {
				t.Fatalf("verb = %q, want setup", probe.Verb)
			}
			project, config := probe.Setup.cli().values()
			if project != tc.wantProject || config != tc.wantConfig {
				t.Errorf("decoded project/config = %q/%q, want %q/%q", project, config, tc.wantProject, tc.wantConfig)
			}
			got, err := probe.Setup.options()
			if err != nil {
				t.Fatalf("setup options returned error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("setup options = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestCLIUsageValidation checks malformed host flag values return plain usage errors.
func TestCLIUsageValidation(t *testing.T) {
	cases := []struct {
		name    string
		run     func() error
		message string
	}{
		{name: "empty project", run: func() error { return validateCLIParams(cliParams{Project: cliStringPtr("")}) }, message: "--project requires a non-empty value"},
		{name: "project looks like flag", run: func() error { return validateCLIParams(cliParams{Project: cliStringPtr("--config")}) }, message: "--project requires a value"},
		{name: "empty config", run: func() error { return validateCLIParams(cliParams{Config: cliStringPtr("")}) }, message: "--config requires a non-empty value"},
		{name: "config looks like flag", run: func() error { return validateCLIParams(cliParams{Config: cliStringPtr("--project")}) }, message: "--config requires a value"},
		{name: "port zero", run: func() error { _, err := (setupParams{MCP: "true", Port: cliIntPtr(0)}).options(); return err }, message: "invalid --port value 0"},
		{name: "port above range", run: func() error { _, err := (setupParams{MCP: "true", Port: cliIntPtr(65536)}).options(); return err }, message: "invalid --port value 65536"},
		{name: "port negative", run: func() error { _, err := (setupParams{MCP: "true", Port: cliIntPtr(-1)}).options(); return err }, message: "invalid --port value -1"},
		{name: "empty daemon", run: func() error { _, err := (setupParams{MCP: "true", Daemon: cliStringPtr("")}).options(); return err }, message: "--daemon requires a non-empty value"},
		{name: "daemon looks like flag", run: func() error {
			_, err := (setupParams{MCP: "true", Daemon: cliStringPtr("--force")}).options()
			return err
		}, message: "--daemon requires a value"},
		{name: "empty client name", run: func() error { _, err := (setupParams{MCP: "true", ClientName: cliStringPtr("")}).options(); return err }, message: "--client-name requires a non-empty value"},
		{name: "client name looks like flag", run: func() error {
			_, err := (setupParams{MCP: "true", ClientName: cliStringPtr("--force")}).options()
			return err
		}, message: "--client-name requires a value"},
		{name: "empty mcp", run: func() error { _, err := (setupParams{MCP: ""}).options(); return err }, message: "--mcp requires a non-empty value"},
		{name: "invalid mcp", run: func() error { _, err := (setupParams{MCP: "maybe"}).options(); return err }, message: `invalid --mcp value "maybe"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.run()
			cliAssertUsageError(t, err)
			if !strings.Contains(err.Error(), tc.message) {
				t.Errorf("error = %q, want it to contain %q", err, tc.message)
			}
		})
	}
}

// TestCommandParseErrorsUseSpeedClasses checks malformed speed command lines keep their config error classes.
func TestCommandParseErrorsUseSpeedClasses(t *testing.T) {
	cases := []struct {
		name   string
		args   []string
		class  error
		detail string
	}{
		{name: "unknown flag on serve", args: []string{"serve", "--bogus"}, class: speedconfig.ErrUnknownKey, detail: "--bogus"},
		{name: "unknown equals flag on migrate", args: []string{"migrate", "--bogus=value"}, class: speedconfig.ErrUnknownKey, detail: "--bogus"},
		{name: "unknown flag on version", args: []string{"version", "--bogus"}, class: speedconfig.ErrUnknownKey, detail: "--bogus"},
		{name: "unknown flag on setup", args: []string{"setup", "--bogus"}, class: speedconfig.ErrUnknownKey, detail: "--bogus"},
		{name: "setup flag on serve", args: []string{"serve", "--port", "5000"}, class: speedconfig.ErrUnknownKey, detail: "--port"},
		{name: "setup flag on migrate", args: []string{"migrate", "--force"}, class: speedconfig.ErrUnknownKey, detail: "--force"},
		{name: "setup flag on version", args: []string{"version", "--mcp=false"}, class: speedconfig.ErrUnknownKey, detail: "--mcp"},
		{name: "project missing value", args: []string{"serve", "--project"}, class: speedconfig.ErrMalformedCommandLine, detail: "--project"},
		{name: "config missing value", args: []string{"serve", "--config"}, class: speedconfig.ErrMalformedCommandLine, detail: "--config"},
		{name: "port missing value", args: []string{"setup", "--port"}, class: speedconfig.ErrMalformedCommandLine, detail: "--port"},
		{name: "daemon missing value", args: []string{"setup", "--daemon"}, class: speedconfig.ErrMalformedCommandLine, detail: "--daemon"},
		{name: "mcp missing value", args: []string{"setup", "--mcp"}, class: speedconfig.ErrMalformedCommandLine, detail: "--mcp"},
		{name: "client name missing value", args: []string{"setup", "--client-name"}, class: speedconfig.ErrMalformedCommandLine, detail: "--client-name"},
		{name: "positional on serve", args: []string{"serve", "extra"}, class: speedconfig.ErrMalformedCommandLine, detail: "positional"},
		{name: "positional on setup", args: []string{"setup", "extra"}, class: speedconfig.ErrMalformedCommandLine, detail: "positional"},
		{name: "positional on version", args: []string{"version", "extra"}, class: speedconfig.ErrMalformedCommandLine, detail: "positional"},
		{name: "setup flag after option terminator", args: []string{"setup", "--", "--force"}, class: speedconfig.ErrMalformedCommandLine, detail: "positional"},
		{name: "positional after option terminator on serve", args: []string{"serve", "--", "extra"}, class: speedconfig.ErrMalformedCommandLine, detail: "positional"},
		{name: "help flag after option terminator on serve", args: []string{"serve", "--", "--help"}, class: speedconfig.ErrMalformedCommandLine, detail: "positional"},
		{name: "port non-numeric", args: []string{"setup", "--port", "http"}, class: speedconfig.ErrTypeMismatch, detail: "whole number"},
		{name: "force invalid boolean", args: []string{"setup", "--force=maybe"}, class: speedconfig.ErrTypeMismatch, detail: "--force"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout, stderr, err := runCommandProbe(t, tc.args)
			if err == nil {
				t.Fatal("Execute returned nil error, want a command-line error")
			}
			if !errors.Is(err, tc.class) {
				t.Errorf("error = %v, want class %v", err, tc.class)
			}
			if stdout != "" {
				t.Errorf("stdout = %q, want empty", stdout)
			}
			if !strings.Contains(stderr, "Error:") || !strings.Contains(stderr, tc.detail) {
				t.Errorf("stderr = %q, want an Error line containing %q", stderr, tc.detail)
			}
		})
	}
}

// TestCommandLineValidation checks host preflight accepts valid help, completion and command lines and rejects unknown commands and malformed help forms.
func TestCommandLineValidation(t *testing.T) {
	valid := []struct {
		name string
		args []string
	}{
		{name: "no arguments"},
		{name: "long help flag", args: []string{"--help"}},
		{name: "short help flag", args: []string{"-h"}},
		{name: "short help flag true equals", args: []string{"-h=true"}},
		{name: "short help flag false equals", args: []string{"-h=false"}},
		{name: "short help flag one equals", args: []string{"-h=1"}},
		{name: "short help flag zero equals", args: []string{"-h=0"}},
		{name: "long help flag true equals", args: []string{"--help=true"}},
		{name: "long help flag false equals", args: []string{"--help=false"}},
		{name: "long help flag one equals", args: []string{"--help=1"}},
		{name: "long help flag zero equals", args: []string{"--help=0"}},
		{name: "short help flag true equals with option terminator", args: []string{"-h=true", "--"}},
		{name: "short help flag false equals with option terminator", args: []string{"-h=false", "--"}},
		{name: "short help flag false equals before command", args: []string{"-h=false", "serve"}},
		{name: "repeated short help flag", args: []string{"-hh"}},
		{name: "repeated short help true equals", args: []string{"-hh=true"}},
		{name: "repeated short help false equals", args: []string{"-hh=false"}},
		{name: "triple short help one equals", args: []string{"-hhh=1"}},
		{name: "help command", args: []string{"help"}},
		{name: "help serve", args: []string{"help", "serve"}},
		{name: "help setup", args: []string{"help", "setup"}},
		{name: "help migrate", args: []string{"help", "migrate"}},
		{name: "help version", args: []string{"help", "version"}},
		{name: "help completion", args: []string{"help", "completion"}},
		{name: "help with project flag after topic", args: []string{"help", "migrate", "--project", "/work/demo"}},
		{name: "help with project flag before topic", args: []string{"--project", "/work/demo", "help", "migrate"}},
		{name: "completion command", args: []string{"completion"}},
		{name: "completion bash", args: []string{"completion", "bash"}},
		{name: "completion zsh", args: []string{"completion", "zsh"}},
		{name: "completion fish", args: []string{"completion", "fish"}},
		{name: "completion powershell", args: []string{"completion", "powershell"}},
		{name: "serve", args: []string{"serve"}},
		{name: "serve help", args: []string{"serve", "--help"}},
		{name: "setup help with project flag", args: []string{"--project", "/work/demo", "setup", "-h"}},
		{name: "config flag before help topic", args: []string{"--config", "one.yaml", "help", "migrate"}},
		{name: "help option terminator alone", args: []string{"help", "--"}},
		{name: "help option terminator before topic", args: []string{"help", "--", "serve"}},
		{name: "help topic before option terminator", args: []string{"help", "migrate", "--"}},
		{name: "help option terminator after flags", args: []string{"help", "--project", "/work/demo", "--", "migrate"}},
		{name: "help short help false equals before option terminator and topic", args: []string{"help", "-h=false", "--", "serve"}},
		{name: "help short help zero equals with topic", args: []string{"help", "-h=0", "migrate"}},
		{name: "help short help true equals before option terminator and topic", args: []string{"help", "-h=true", "--", "setup"}},
		{name: "completion option terminator alone", args: []string{"completion", "--"}},
		{name: "completion shell before option terminator", args: []string{"completion", "bash", "--"}},
		{name: "completion shell after option terminator", args: []string{"completion", "--", "bash"}},
		{name: "completion short help false equals before option terminator and shell", args: []string{"completion", "-h=false", "--", "bash"}},
		{name: "completion short help true equals before option terminator and shell", args: []string{"completion", "-h=true", "--", "bash"}},
		{name: "completion short help zero equals with shell", args: []string{"completion", "-h=0", "zsh"}},
		{name: "long help flag with option terminator", args: []string{"--help", "--"}},
		{name: "root option terminator alone", args: []string{"--"}},
	}
	for _, tc := range valid {
		t.Run("valid "+tc.name, func(t *testing.T) {
			if err := validateHostCommandLine(tc.args); err != nil {
				t.Errorf("validateHostCommandLine(%q) = %v, want nil", tc.args, err)
			}
		})
	}

	invalid := []struct {
		name    string
		args    []string
		message string
	}{
		{name: "unknown command", args: []string{"bogus"}, message: "unknown command"},
		{name: "unknown command with long help flag", args: []string{"bogus", "--help"}, message: "unknown command"},
		{name: "unknown command with short help flag", args: []string{"bogus", "-h"}, message: "unknown command"},
		{name: "unknown command with short help equals flag", args: []string{"bogus", "-h=false"}, message: "unknown command"},
		{name: "long help flag before unknown command", args: []string{"--help", "bogus"}, message: "unknown command"},
		{name: "short help flag before unknown command", args: []string{"-h", "bogus"}, message: "unknown command"},
		{name: "short help true equals flag before unknown command", args: []string{"-h=true", "bogus"}, message: "unknown command"},
		{name: "short help false equals flag before unknown command", args: []string{"-h=false", "bogus"}, message: "unknown command"},
		{name: "project flag before unknown command with help", args: []string{"--project", "/work/demo", "bogus", "--help"}, message: "unknown command"},
		{name: "unknown help topic", args: []string{"help", "bogus"}, message: "unknown help topic"},
		{name: "extra help argument", args: []string{"help", "migrate", "extra"}, message: `unexpected argument "extra" for help`},
		{name: "extra help verb", args: []string{"help", "serve", "setup"}, message: `unexpected argument "setup" for help`},
		{name: "unknown completion command", args: []string{"completion", "bogus"}, message: "unknown command"},
		{name: "unknown completion command with help", args: []string{"completion", "bogus", "--help"}, message: "unknown command"},
		{name: "unknown help topic after option terminator", args: []string{"help", "--", "bogus"}, message: "unknown help topic"},
		{name: "extra help argument after option terminator", args: []string{"help", "migrate", "--", "extra"}, message: `unexpected argument "extra" for help`},
		{name: "extra help argument with topic after option terminator", args: []string{"help", "--", "migrate", "extra"}, message: `unexpected argument "extra" for help`},
		{name: "help flag as topic after option terminator", args: []string{"help", "--", "--help"}, message: `unknown help topic "--help"`},
		{name: "help flag as extra argument after option terminator", args: []string{"help", "migrate", "--", "--help"}, message: `unexpected argument "--help" for help`},
		{name: "host flag as topic after option terminator", args: []string{"help", "--", "--project"}, message: `unknown help topic "--project"`},
		{name: "unknown completion command after option terminator", args: []string{"completion", "--", "bogus"}, message: "unknown command"},
		{name: "unknown completion command with help after option terminator", args: []string{"completion", "--", "bogus", "--help"}, message: "unknown command"},
		{name: "extra completion argument after option terminator", args: []string{"completion", "--", "bash", "extra"}, message: `unexpected argument "extra" for completion`},
		{name: "help flag as completion shell after option terminator", args: []string{"completion", "--", "--help"}, message: `unknown command "--help"`},
		{name: "unknown command after help flag and option terminator", args: []string{"--help", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help flag and option terminator", args: []string{"-h", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help true equals and option terminator", args: []string{"-h=true", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help false equals and option terminator", args: []string{"-h=false", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help one equals and option terminator", args: []string{"-h=1", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after short help zero equals and option terminator", args: []string{"-h=0", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after repeated short help flag and option terminator", args: []string{"-hh", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after repeated short help true equals and option terminator", args: []string{"-hh=true", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after long help true equals and option terminator", args: []string{"--help=true", "--", "bogus"}, message: "unknown command"},
		{name: "unknown command after long help false equals and option terminator", args: []string{"--help=false", "--", "bogus"}, message: "unknown command"},
		{name: "known command after help flag and option terminator", args: []string{"--help", "--", "serve"}, message: "unknown command"},
		{name: "known command after short help false equals and option terminator", args: []string{"-h=false", "--", "serve"}, message: "unknown command"},
		{name: "known command after option terminator", args: []string{"--", "serve"}, message: "unknown command"},
		{name: "help flag after option terminator at root", args: []string{"--", "--help"}, message: "unknown command"},
		{name: "help short help equals flag after option terminator at root", args: []string{"--", "-h=false"}, message: "unknown command"},
		{name: "unknown help topic after short help false equals and option terminator", args: []string{"help", "-h=false", "--", "bogus"}, message: "unknown help topic"},
		{name: "unknown help topic after short help true equals and option terminator", args: []string{"help", "-h=true", "--", "bogus"}, message: "unknown help topic"},
		{name: "unknown help topic after short help zero equals", args: []string{"help", "-h=0", "bogus"}, message: "unknown help topic"},
		{name: "extra help argument after short help false equals and option terminator", args: []string{"help", "-h=false", "--", "migrate", "extra"}, message: `unexpected argument "extra" for help`},
		{name: "unknown help topic after repeated short help false equals and option terminator", args: []string{"help", "-hh=false", "--", "bogus"}, message: "unknown help topic"},
		{name: "unknown completion command after short help false equals and option terminator", args: []string{"completion", "-h=false", "--", "bogus"}, message: "unknown command"},
		{name: "unknown completion command after repeated short help false equals and option terminator", args: []string{"completion", "-hh=false", "--", "bogus"}, message: "unknown command"},
		{name: "unknown completion command after short help true equals and option terminator", args: []string{"completion", "-h=true", "--", "bogus"}, message: "unknown command"},
		{name: "unknown completion command after short help zero equals", args: []string{"completion", "-h=0", "bogus"}, message: "unknown command"},
		{name: "extra completion argument after short help false equals and option terminator", args: []string{"completion", "-h=false", "--", "bash", "extra"}, message: `unexpected argument "extra" for completion`},
	}
	for _, tc := range invalid {
		t.Run("invalid "+tc.name, func(t *testing.T) {
			err := validateHostCommandLine(tc.args)
			if err == nil {
				t.Fatalf("validateHostCommandLine(%q) = nil, want a usage error", tc.args)
			}
			if !strings.Contains(err.Error(), tc.message) {
				t.Errorf("error = %q, want it to contain %q", err, tc.message)
			}
			var identified interface{ identifier() string }
			if errors.As(err, &identified) {
				t.Errorf("usage error %q carries identifier %q", err, identified.identifier())
			}
		})
	}

	// Every boolean spelling pflag's bool value accepts is recognized as a help flag in both the short and long forms.
	boolValues := []string{"1", "t", "T", "TRUE", "true", "True", "0", "f", "F", "FALSE", "false", "False"}
	for _, prefix := range []string{"-h=", "-hh=", "--help="} {
		for _, value := range boolValues {
			arg := prefix + value
			t.Run("valid help bool "+arg, func(t *testing.T) {
				if err := validateHostCommandLine([]string{arg}); err != nil {
					t.Errorf("validateHostCommandLine(%q) = %v, want nil", []string{arg}, err)
				}
			})
			t.Run("invalid help bool "+arg+" before unknown command", func(t *testing.T) {
				args := []string{arg, "--", "bogus"}
				err := validateHostCommandLine(args)
				if err == nil {
					t.Fatalf("validateHostCommandLine(%q) = nil, want a usage error", args)
				}
				if !strings.Contains(err.Error(), "unknown command") {
					t.Errorf("error = %q, want it to contain %q", err, "unknown command")
				}
			})
		}
	}
}

// TestCLIVersionOutput checks the fixed program name and version line.
func TestCLIVersionOutput(t *testing.T) {
	wantLine := "merge-train " + version.Version
	if got := versionLine(); got != wantLine {
		t.Fatalf("versionLine() = %q, want %q", got, wantLine)
	}
	var buf bytes.Buffer
	if err := printVersion(&buf); err != nil {
		t.Fatalf("printVersion returned error: %v", err)
	}
	if got, want := buf.String(), wantLine+"\n"; got != want {
		t.Fatalf("version output = %q, want %q", got, want)
	}
}
