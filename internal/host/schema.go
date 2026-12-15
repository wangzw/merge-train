package host

import (
	speedconfig "github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
)

const hostModuleName = "host"

const (
	defaultBackupKeep    = 5
	defaultDaemon        = "none"
	defaultMCPClientName = "merge-train"
)

type hostConfig struct {
	BackupKeep    int    `config:"backup-keep"`
	Daemon        string `config:"daemon"`
	MCPClientName string `config:"mcp-client-name"`
}

func defaultHostConfig() hostConfig {
	return hostConfig{
		BackupKeep:    defaultBackupKeep,
		Daemon:        defaultDaemon,
		MCPClientName: defaultMCPClientName,
	}
}

func hostConfigSchema() speedconfig.Schema {
	defaults := defaultHostConfig()
	return speedconfig.Schema{
		Namespace: hostModuleName,
		Mounts:    []speedconfig.Mount{{Value: &defaults}},
		Items: map[string]speedconfig.Item{
			"backup-keep": {
				Origins:     speedconfig.OriginPrimary,
				Description: "the number of database backups to keep",
			},
			"daemon": {
				Origins:     speedconfig.OriginPrimary,
				Description: "the managed service kind used to run serve",
			},
			"mcp-client-name": {
				Origins:     speedconfig.OriginPrimary,
				Description: "the MCP client key registered in .mcp.json",
			},
		},
	}
}

// Module returns the schema-only host module descriptor.
func Module() core.Module {
	return core.Module{
		Name:      hostModuleName,
		Resources: []any{hostConfigSchema()},
	}
}

type commandHostConfig struct {
	Project *string `config:"project"`
}

func commandHostSchema() speedconfig.Schema {
	return speedconfig.Schema{
		Namespace: hostModuleName,
		Mounts:    []speedconfig.Mount{{Value: &commandHostConfig{}}},
		Items: map[string]speedconfig.Item{
			"project": {
				Origins:     speedconfig.OriginFlag,
				FlagName:    "project",
				Placeholder: "DIR",
				Description: "Project root (default: current git worktree root)",
			},
		},
	}
}

func commandHostModule() core.Module {
	return core.Module{
		Name:      hostModuleName,
		Resources: []any{commandHostSchema()},
	}
}

func init() { core.ProcessRegistry.Register(Module()) }
