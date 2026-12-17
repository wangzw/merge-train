package train

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

const (
	errorCodeInvalidRequest  = "invalid-request"
	errorCodeNotFound        = "not-found"
	errorCodeCursorExpired   = "cursor-expired"
	errorCodeInvalidState    = "invalid-state"
	errorCodeConflict        = "conflict"
	errorCodeGitHubError     = "github-error"
	errorCodeTimeout         = "timeout"
	errorCodeAuthError       = "auth-error"
	errorCodeRateLimited     = "rate-limited"
	errorCodeBranchProtected = "branch-protected"
	errorCodeConfigError     = "config-error"
)

func newConfigError(key, value, detail string) *problem.ConfigError {
	return &problem.ConfigError{Key: key, Value: value, Detail: detail}
}

func newProblemError(status int, code, title, detail string, ext problem.Extensions, headers map[string]string) *problem.Error {
	return &problem.Error{
		Status:  status,
		Type:    problem.ProblemTypePrefix + code,
		Title:   title,
		Detail:  detail,
		Ext:     ext,
		Headers: headers,
	}
}

func newInvalidRequestProblem(detail string, ext problem.Extensions) *problem.Error {
	return newProblemError(http.StatusBadRequest, errorCodeInvalidRequest, "invalid request", detail, ext, nil)
}

func newInvalidStateProblem(title, detail string, ext problem.Extensions) *problem.Error {
	if title == "" {
		title = "invalid state"
	}
	return newProblemError(http.StatusConflict, errorCodeInvalidState, title, detail, ext, nil)
}

func newConflictProblem(title, detail string, ext problem.Extensions) *problem.Error {
	if title == "" {
		title = "conflict"
	}
	return newProblemError(http.StatusConflict, errorCodeConflict, title, detail, ext, nil)
}

func newNotFoundProblem(title, detail string) *problem.Error {
	if title == "" {
		title = "resource not found"
	}
	return newProblemError(http.StatusNotFound, errorCodeNotFound, title, detail, nil, nil)
}

func newCursorExpiredProblem(oldestSupported, latest int64) *problem.Error {
	return newProblemError(
		http.StatusGone,
		errorCodeCursorExpired,
		"cursor expired",
		"events after the requested cursor have been cleaned up",
		problem.Extensions{
			"oldest_supported_cursor": oldestSupported,
			"latest_cursor":           latest,
		},
		nil,
	)
}

func problemFromGitHub(err error, notFoundDetail, conflictDetail string) *problem.Error {
	if err == nil {
		return nil
	}
	var ghErr *github.Error
	if !errors.As(err, &ghErr) || ghErr == nil {
		return newProblemError(http.StatusBadGateway, errorCodeGitHubError, "GitHub request failed", "upstream request failed", nil, nil)
	}
	message := strings.TrimSpace(ghErr.Message)
	switch ghErr.Kind {
	case github.Auth:
		if message == "" {
			message = "GitHub rejected the credentials"
		}
		return newProblemError(http.StatusBadGateway, errorCodeAuthError, "GitHub authentication failed", message, nil, nil)
	case github.RateLimited:
		if message == "" {
			message = "GitHub rate limit exceeded"
		}
		var headers map[string]string
		if ghErr.RetryAfter > 0 {
			seconds := int64((ghErr.RetryAfter + time.Second - 1) / time.Second)
			headers = map[string]string{"Retry-After": strconv.FormatInt(seconds, 10)}
		}
		return newProblemError(http.StatusServiceUnavailable, errorCodeRateLimited, "GitHub rate limited", message, nil, headers)
	case github.NotFound:
		detail := notFoundDetail
		if detail == "" {
			detail = "GitHub resource not found"
		}
		return newNotFoundProblem("not found", detail)
	case github.Conflict:
		detail := conflictDetail
		if detail == "" {
			detail = "GitHub reported a conflict"
		}
		return newConflictProblem("conflict", detail, nil)
	case github.BranchProtected:
		if message == "" {
			message = "target branch protection rejected the update"
		}
		return newProblemError(http.StatusConflict, errorCodeBranchProtected, "branch protected", message, nil, nil)
	default:
		if message == "" {
			message = "GitHub returned an error"
		}
		return newProblemError(http.StatusBadGateway, errorCodeGitHubError, "GitHub request failed", message, nil, nil)
	}
}
