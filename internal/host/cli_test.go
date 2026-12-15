package host

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/merge-train/internal/version"
)

func cliIntPtr(value int) *int { return &value }

func cliStringPtr(value string) *string { return &value }

func cliAssertUsageError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("parseCommand returned nil error, want a usage error")
	}
	var identified interface{ identifier() string }
	if errors.As(err, &identified) {
		t.Fatalf("parseCommand error %q carries identifier %q, want a plain usage error", err, identified.identifier())
	}
}

// TestCLIParseCommandLocatesHostFlagsBeforeAndAfterVerb checks that --project and --config are accepted on either side of every verb.
func TestCLIParseCommandLocatesHostFlagsBeforeAndAfterVerb(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want parsedCommand
	}{
		{
			name: "serve without host flags",
			args: []string{"serve"},
			want: parsedCommand{Kind: commandServe},
		},
		{
			name: "serve with project before verb",
			args: []string{"--project", "/work/demo", "serve"},
			want: parsedCommand{Kind: commandServe, Project: "/work/demo"},
		},
		{
			name: "serve with project after verb",
			args: []string{"serve", "--project", "/work/demo"},
			want: parsedCommand{Kind: commandServe, Project: "/work/demo"},
		},
		{
			name: "setup with equals forms",
			args: []string{"setup", "--project=/work/demo", "--config=/work/demo/custom.yaml"},
			want: parsedCommand{
				Kind:    commandSetup,
				Project: "/work/demo",
				Config:  "/work/demo/custom.yaml",
				Setup:   setupOptions{MCP: true},
			},
		},
		{
			name: "migrate with config before and project after",
			args: []string{"--config", "conf/dev.yaml", "migrate", "--project", "/work/demo"},
			want: parsedCommand{Kind: commandMigrate, Project: "/work/demo", Config: "conf/dev.yaml"},
		},
		{
			name: "later host flag wins",
			args: []string{"--project", "/first", "serve", "--project", "/second", "--config=one.yaml", "--config", "two.yaml"},
			want: parsedCommand{Kind: commandServe, Project: "/second", Config: "two.yaml"},
		},
		{
			name: "version has no project requirement",
			args: []string{"version"},
			want: parsedCommand{Kind: commandVersion},
		},
		{
			name: "version ignores host flag values during parsing",
			args: []string{"--project", "/does/not/exist", "version", "--config", "missing.yaml"},
			want: parsedCommand{Kind: commandVersion, Project: "/does/not/exist", Config: "missing.yaml"},
		},
		{
			name: "setup with host flags interleaved among setup flags",
			args: []string{"setup", "--port", "5000", "--project", "/work/demo", "--client-name", "train-dev", "--config", "alt.yaml"},
			want: parsedCommand{
				Kind:    commandSetup,
				Project: "/work/demo",
				Config:  "alt.yaml",
				Setup: setupOptions{
					Port:       cliIntPtr(5000),
					MCP:        true,
					ClientName: cliStringPtr("train-dev"),
				},
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := parseCommand(c.args)
			if err != nil {
				t.Fatalf("parseCommand(%q) returned error: %v", c.args, err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("parseCommand(%q) = %+v, want %+v", c.args, got, c.want)
			}
		})
	}
}

// TestCLIParseCommandHelp checks help flags and the help command select the help action without resolving a project.
func TestCLIParseCommandHelp(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "long flag", args: []string{"--help"}},
		{name: "short flag", args: []string{"-h"}},
		{name: "help command", args: []string{"help"}},
		{name: "served after command", args: []string{"serve", "--help"}},
		{name: "setup short flag", args: []string{"--project", "/work/demo", "setup", "-h"}},
		{name: "help subcommand", args: []string{"help", "migrate"}},
		{name: "version help", args: []string{"version", "-h"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := parseCommand(c.args)
			if err != nil {
				t.Fatalf("parseCommand(%q) returned error: %v", c.args, err)
			}
			if string(got.Kind) != "help" {
				t.Errorf("parseCommand(%q) = kind %q, want help", c.args, got.Kind)
			}
		})
	}
}

// TestCLIParseCommandSetupOptions checks all setup flags, their defaults and both flag-value forms.
func TestCLIParseCommandSetupOptions(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want setupOptions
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
			name: "all flags with equals",
			args: []string{"setup", "--port=65535", "--daemon=auto", "--mcp=true", "--client-name=dev", "--force=false"},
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
			args: []string{"setup", "--port", "5000", "--port=5001", "--daemon", "none", "--daemon=launchd", "--mcp=false", "--mcp=true"},
			want: setupOptions{
				Port:   cliIntPtr(5001),
				Daemon: cliStringPtr("launchd"),
				MCP:    true,
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := parseCommand(c.args)
			if err != nil {
				t.Fatalf("parseCommand(%q) returned error: %v", c.args, err)
			}
			if got.Kind != commandSetup {
				t.Fatalf("Kind = %q, want setup", got.Kind)
			}
			if !reflect.DeepEqual(got.Setup, c.want) {
				t.Errorf("Setup = %+v, want %+v", got.Setup, c.want)
			}
		})
	}
}

// TestCLIParseCommandUsageErrors checks that malformed invocations return plain usage errors without an identifier.
func TestCLIParseCommandUsageErrors(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"no arguments", nil},
		{"empty arguments", []string{}},
		{"unknown verb", []string{"bogus"}},
		{"global flag as verb", []string{"--unknown", "serve"}},
		{"missing command after host flags", []string{"--project", "/work/demo"}},
		{"unexpected positional on serve", []string{"serve", "extra"}},
		{"unknown flag on serve", []string{"serve", "--bogus"}},
		{"unknown equals flag on migrate", []string{"migrate", "--bogus=value"}},
		{"unknown flag on version", []string{"version", "--bogus"}},
		{"unexpected positional on version", []string{"version", "extra"}},
		{"unknown flag on setup", []string{"setup", "--bogus"}},
		{"unexpected positional on setup", []string{"setup", "extra"}},
		{"project missing value", []string{"serve", "--project"}},
		{"project empty equals value", []string{"serve", "--project="}},
		{"config missing value", []string{"serve", "--config"}},
		{"config empty equals value", []string{"serve", "--config="}},
		{"port missing value", []string{"setup", "--port"}},
		{"port below range", []string{"setup", "--port", "0"}},
		{"port above range", []string{"setup", "--port", "65536"}},
		{"port negative", []string{"setup", "--port", "-1"}},
		{"port non-numeric", []string{"setup", "--port", "http"}},
		{"port equals out of range", []string{"setup", "--port=70000"}},
		{"daemon missing value", []string{"setup", "--daemon"}},
		{"daemon empty equals value", []string{"setup", "--daemon="}},
		{"mcp missing value", []string{"setup", "--mcp"}},
		{"mcp invalid word", []string{"setup", "--mcp", "yes"}},
		{"mcp invalid equals word", []string{"setup", "--mcp=maybe"}},
		{"mcp empty equals value", []string{"setup", "--mcp="}},
		{"client name missing value", []string{"setup", "--client-name"}},
		{"client name empty equals value", []string{"setup", "--client-name="}},
		{"client name before another flag", []string{"setup", "--client-name", "--force"}},
		{"daemon before another flag", []string{"setup", "--daemon", "--force"}},
		{"project before another flag", []string{"--project", "--config", "c.yaml", "serve"}},
		{"force invalid boolean", []string{"setup", "--force=maybe"}},
		{"unknown help topic", []string{"help", "bogus"}},
		{"unknown command with help flag", []string{"bogus", "--help"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := parseCommand(c.args)
			cliAssertUsageError(t, err)
		})
	}
}

// TestCLIParseCommandRejectsSetupFlagsOnOtherCommands checks that serve, migrate and version reject every setup-only switch.
func TestCLIParseCommandRejectsSetupFlagsOnOtherCommands(t *testing.T) {
	setupFlags := [][]string{
		{"--port", "5000"},
		{"--port=5000"},
		{"--daemon", "none"},
		{"--daemon=none"},
		{"--mcp", "false"},
		{"--mcp=false"},
		{"--client-name", "dev"},
		{"--client-name=dev"},
		{"--force"},
		{"--force=true"},
	}
	for _, command := range []string{"serve", "migrate", "version"} {
		for _, flagArgs := range setupFlags {
			args := append([]string{command}, flagArgs...)
			t.Run(strings.Join(args, "_"), func(t *testing.T) {
				_, err := parseCommand(args)
				cliAssertUsageError(t, err)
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
