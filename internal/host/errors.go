package host

import (
	"errors"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/mcp"

	"github.com/wangzw/merge-train/internal/problem"
)

type notAProjectError struct {
	path   string
	detail string
}

func (e *notAProjectError) Error() string {
	switch {
	case e.path == "" && e.detail == "":
		return "not-a-project: not a git worktree"
	case e.path == "":
		return "not-a-project: " + e.detail
	case e.detail == "":
		return "not-a-project: " + e.path
	default:
		return "not-a-project: " + e.path + ": " + e.detail
	}
}

func (e *notAProjectError) identifier() string { return "not-a-project" }

var configErrorSentinels = []error{
	speedhttp.ErrInvalidConfig,
	speedhttp.ErrClaimConflict,
	speedhttp.ErrUnclaimedRoute,
	speedhttp.ErrUnknownEndpoint,
	speedhttp.ErrUnknownListener,
	speedhttp.ErrRouteConflict,
	speedhttp.ErrMiddlewareCycle,
	speedhttp.ErrStageConflict,
	speedhttp.ErrInvalidSpec,
	mcp.ErrInvalidConfig,
}

func classifyError(err error) (string, int) {
	if err == nil {
		return "", 0
	}
	var identified interface{ identifier() string }
	if errors.As(err, &identified) {
		if identifier := identified.identifier(); identifier != "" {
			if exitCode, ok := identifierExitCode(identifier); ok {
				return identifier, exitCode
			}
		}
	}
	var configErr *problem.ConfigError
	if errors.As(err, &configErr) {
		return "config-error", 2
	}
	for _, sentinel := range configErrorSentinels {
		if errors.Is(err, sentinel) {
			return "config-error", 2
		}
	}
	return "startup-failed", 1
}

func identifierExitCode(identifier string) (int, bool) {
	switch identifier {
	case "not-a-project", "config-error", "port-exhausted", "setup-permission", "mcp-config-invalid", "managed-config-failed":
		return 2, true
	case "lock-held", "port-in-use", "backup-failed", "migration-failed", "startup-failed":
		return 1, true
	default:
		return 0, false
	}
}
