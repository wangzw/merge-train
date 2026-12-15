package host

import (
	"fmt"
	"io"
	"strconv"
	"strings"

	speedconfig "github.com/vislake/speed/pkg/config"

	"github.com/wangzw/merge-train/internal/version"
)

const programName = "merge-train"

type cliParams struct {
	Project *string `config:"project"`
	Config  *string `config:"config"`
}

type setupParams struct {
	Project    *string `config:"project"`
	Config     *string `config:"config"`
	Port       *int    `config:"port"`
	Daemon     *string `config:"daemon"`
	MCP        string  `config:"mcp"`
	ClientName *string `config:"client-name"`
	Force      bool    `config:"force"`
}

type setupOptions struct {
	Port       *int
	Daemon     *string
	MCP        bool
	ClientName *string
	Force      bool
}

func (p cliParams) values() (project, config string) {
	if p.Project != nil {
		project = *p.Project
	}
	if p.Config != nil {
		config = *p.Config
	}
	return project, config
}

func (p setupParams) cli() cliParams {
	return cliParams{Project: p.Project, Config: p.Config}
}

func (p setupParams) options() (setupOptions, error) {
	if err := validateSetupParams(p); err != nil {
		return setupOptions{}, err
	}
	mcp, err := strconv.ParseBool(p.MCP)
	if err != nil {
		return setupOptions{}, fmt.Errorf("invalid --mcp value %q: must be true or false", p.MCP)
	}
	return setupOptions{
		Port:       p.Port,
		Daemon:     p.Daemon,
		MCP:        mcp,
		ClientName: p.ClientName,
		Force:      p.Force,
	}, nil
}

func validateCLIParams(p cliParams) error {
	if err := validateTextFlag("project", p.Project); err != nil {
		return err
	}
	return validateTextFlag("config", p.Config)
}

func validateSetupParams(p setupParams) error {
	if err := validateCLIParams(p.cli()); err != nil {
		return err
	}
	if p.Port != nil && (*p.Port < 1 || *p.Port > 65535) {
		return fmt.Errorf("invalid --port value %d: must be an integer between 1 and 65535", *p.Port)
	}
	if err := validateTextFlag("daemon", p.Daemon); err != nil {
		return err
	}
	if err := validateTextFlag("client-name", p.ClientName); err != nil {
		return err
	}
	if p.MCP == "" {
		return fmt.Errorf("flag --mcp requires a non-empty value")
	}
	if _, err := strconv.ParseBool(p.MCP); err != nil {
		return fmt.Errorf("invalid --mcp value %q: must be true or false", p.MCP)
	}
	return nil
}

func validateTextFlag(name string, value *string) error {
	if value == nil {
		return nil
	}
	if *value == "" {
		return fmt.Errorf("flag --%s requires a non-empty value", name)
	}
	if strings.HasPrefix(*value, "--") {
		return fmt.Errorf("flag --%s requires a value", name)
	}
	return nil
}

func hostCommonItems() map[string]speedconfig.Item {
	return map[string]speedconfig.Item{
		"project": {
			Origins:     speedconfig.OriginFlag,
			FlagName:    "project",
			Placeholder: "DIR",
			Description: "Project root (default: current git worktree root)",
		},
		"config": {
			Origins:     speedconfig.OriginFlag,
			FlagName:    "config",
			Placeholder: "FILE",
			Description: "Project configuration file (default: <project>/.merge-train/config.yaml)",
		},
	}
}

func setupItems() map[string]speedconfig.Item {
	items := hostCommonItems()
	items["port"] = speedconfig.Item{
		Origins:     speedconfig.OriginFlag,
		FlagName:    "port",
		Placeholder: "PORT",
		Description: "Loopback port to use (1-65535)",
	}
	items["daemon"] = speedconfig.Item{
		Origins:     speedconfig.OriginFlag,
		FlagName:    "daemon",
		Placeholder: "KIND",
		Description: "Daemon mode: none, auto, launchd or systemd",
	}
	items["mcp"] = speedconfig.Item{
		Origins:     speedconfig.OriginFlag,
		FlagName:    "mcp",
		Placeholder: "BOOL",
		Description: "Update .mcp.json",
	}
	items["client-name"] = speedconfig.Item{
		Origins:     speedconfig.OriginFlag,
		FlagName:    "client-name",
		Placeholder: "NAME",
		Description: "MCP server name in .mcp.json",
	}
	items["force"] = speedconfig.Item{
		Origins:     speedconfig.OriginFlag,
		FlagName:    "force",
		Description: "Rewrite the project configuration from the template",
	}
	return items
}

func serveClientSpec() speedconfig.ClientSpec {
	return speedconfig.ClientSpec{
		Short:  "Run the merge-train service in the foreground",
		Long:   "Run the merge-train service in the foreground until SIGINT or SIGTERM arrives.",
		Params: &cliParams{},
		Items:  hostCommonItems(),
	}
}

func migrateClientSpec() speedconfig.ClientSpec {
	return speedconfig.ClientSpec{
		Short:  "Apply pending database migrations and exit",
		Long:   "Apply pending database migrations and exit.",
		Params: &cliParams{},
		Items:  hostCommonItems(),
	}
}

func setupClientSpec() speedconfig.ClientSpec {
	return speedconfig.ClientSpec{
		Short:  "Initialize or validate a project configuration and runtime",
		Long:   "Initialize or validate a project configuration and runtime, update .mcp.json and apply migrations.",
		Params: &setupParams{MCP: "true"},
		Items:  setupItems(),
	}
}

func versionClientSpec() speedconfig.ClientSpec {
	return speedconfig.ClientSpec{
		Short:  "Print the merge-train version",
		Long:   "Print the merge-train version and exit without requiring a project.",
		Params: &cliParams{},
		Items:  hostCommonItems(),
	}
}

func versionLine() string {
	return programName + " " + version.Version
}

func printVersion(stdout io.Writer) error {
	_, err := fmt.Fprintln(stdout, versionLine())
	return err
}
