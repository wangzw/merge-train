package train

import (
	"net/http"
	"time"

	"github.com/wangzw/merge-train/internal/problem"
)

const syncTimeout = 30 * time.Second

func newSyncTimeoutProblem() *problem.Error {
	return newProblemError(
		http.StatusGatewayTimeout,
		errorCodeTimeout,
		"timeout",
		"the reconciliation tick did not finish within 30 seconds; a tick that has started continues in the background",
		nil,
		nil,
	)
}

func syncValidateTarget(s *Service, target string) *problem.Error {
	if target == "" {
		allowed := append([]string(nil), s.cfg.AllowedTargets...)
		return newInvalidRequestProblem("target must be a non-empty branch name", problem.Extensions{
			"target":          target,
			"allowed_targets": allowed,
		})
	}
	if !s.cfg.allowsTarget(target) {
		allowed := append([]string(nil), s.cfg.AllowedTargets...)
		return newInvalidRequestProblem("target is not allowed", problem.Extensions{
			"target":          target,
			"allowed_targets": allowed,
		})
	}
	return nil
}
