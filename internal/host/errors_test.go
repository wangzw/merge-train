package host

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/mcp"

	"github.com/wangzw/merge-train/internal/problem"
)

type errorTestIdentified struct {
	id string
}

func (e errorTestIdentified) Error() string { return e.id + ": test failure" }

func (e errorTestIdentified) identifier() string { return e.id }

// TestErrorClassifyIdentifiedErrors checks every design error identifier maps to its exit code directly and when wrapped.
func TestErrorClassifyIdentifiedErrors(t *testing.T) {
	cases := []struct {
		identifier string
		exitCode   int
	}{
		{"not-a-project", 2},
		{"config-error", 2},
		{"port-exhausted", 2},
		{"setup-permission", 2},
		{"mcp-config-invalid", 2},
		{"managed-config-failed", 2},
		{"lock-held", 1},
		{"port-in-use", 1},
		{"backup-failed", 1},
		{"migration-failed", 1},
		{"startup-failed", 1},
	}
	for _, c := range cases {
		t.Run(c.identifier, func(t *testing.T) {
			direct := errorTestIdentified{id: c.identifier}
			if gotID, gotCode := classifyError(direct); gotID != c.identifier || gotCode != c.exitCode {
				t.Errorf("classifyError(direct %q) = (%q, %d), want (%q, %d)", c.identifier, gotID, gotCode, c.identifier, c.exitCode)
			}
			wrapped := fmt.Errorf("outer context: %w", direct)
			if gotID, gotCode := classifyError(wrapped); gotID != c.identifier || gotCode != c.exitCode {
				t.Errorf("classifyError(wrapped %q) = (%q, %d), want (%q, %d)", c.identifier, gotID, gotCode, c.identifier, c.exitCode)
			}
		})
	}
}

// TestErrorClassifyConfigErrorSources checks config-error is reported for problem.ConfigError and speed sentinel errors.
func TestErrorClassifyConfigErrorSources(t *testing.T) {
	configErr := &problem.ConfigError{Key: "http.listeners.loopback.drain-timeout", Value: "30s", Detail: "must be greater than 30s"}
	if !strings.HasPrefix(configErr.Error(), "config-error: ") {
		t.Errorf("ConfigError.Error() = %q, want config-error prefix", configErr.Error())
	}
	cases := []struct {
		name string
		err  error
	}{
		{"problem.ConfigError value", configErr},
		{"problem.ConfigError wrapped", fmt.Errorf("validating host keys: %w", configErr)},
		{"speedhttp.ErrInvalidConfig", speedhttp.ErrInvalidConfig},
		{"speedhttp.ErrInvalidConfig wrapped", fmt.Errorf("http config: %w", speedhttp.ErrInvalidConfig)},
		{"speedhttp.ErrClaimConflict", speedhttp.ErrClaimConflict},
		{"speedhttp.ErrClaimConflict wrapped", fmt.Errorf("http prepare: %w", speedhttp.ErrClaimConflict)},
		{"speedhttp.ErrUnclaimedRoute", speedhttp.ErrUnclaimedRoute},
		{"speedhttp.ErrUnclaimedRoute wrapped", fmt.Errorf("http serve: %w", speedhttp.ErrUnclaimedRoute)},
		{"speedhttp.ErrUnknownEndpoint", speedhttp.ErrUnknownEndpoint},
		{"speedhttp.ErrUnknownEndpoint wrapped", fmt.Errorf("http endpoint lookup: %w", speedhttp.ErrUnknownEndpoint)},
		{"speedhttp.ErrUnknownListener", speedhttp.ErrUnknownListener},
		{"speedhttp.ErrUnknownListener wrapped", fmt.Errorf("http listener lookup: %w", speedhttp.ErrUnknownListener)},
		{"speedhttp.ErrRouteConflict", speedhttp.ErrRouteConflict},
		{"speedhttp.ErrRouteConflict wrapped", fmt.Errorf("http mount: %w", speedhttp.ErrRouteConflict)},
		{"speedhttp.ErrInvalidSpec", speedhttp.ErrInvalidSpec},
		{"speedhttp.ErrInvalidSpec wrapped", fmt.Errorf("http spec: %w", speedhttp.ErrInvalidSpec)},
		{"mcp.ErrInvalidConfig", mcp.ErrInvalidConfig},
		{"mcp.ErrInvalidConfig wrapped", fmt.Errorf("mcp config: %w", mcp.ErrInvalidConfig)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if gotID, gotCode := classifyError(c.err); gotID != "config-error" || gotCode != 2 {
				t.Errorf("classifyError(%v) = (%q, %d), want (%q, 2)", c.err, gotID, gotCode, "config-error")
			}
		})
	}
}

// TestErrorClassifyNotAProjectError checks the concrete project error carries the identifier and error prefix.
func TestErrorClassifyNotAProjectError(t *testing.T) {
	err := &notAProjectError{path: "/work/plain", detail: "not a git repository"}
	if !strings.HasPrefix(err.Error(), "not-a-project: ") {
		t.Errorf("Error() = %q, want not-a-project prefix", err.Error())
	}
	if !strings.Contains(err.Error(), "/work/plain") {
		t.Errorf("Error() = %q, want path", err.Error())
	}
	if err.identifier() != "not-a-project" {
		t.Errorf("identifier() = %q, want not-a-project", err.identifier())
	}
	if gotID, gotCode := classifyError(fmt.Errorf("resolve: %w", err)); gotID != "not-a-project" || gotCode != 2 {
		t.Errorf("classifyError(wrapped) = (%q, %d), want (%q, 2)", gotID, gotCode, "not-a-project")
	}
}

// TestErrorClassifyUnknownAndNil checks unrecognized errors become startup-failed and nil reports success.
func TestErrorClassifyUnknownAndNil(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		wantID   string
		wantCode int
	}{
		{"nil", nil, "", 0},
		{"plain error", errors.New("boom"), "startup-failed", 1},
		{"wrapped plain error", fmt.Errorf("module start: %w", errors.New("boom")), "startup-failed", 1},
		{"text-only config error", errors.New("config-error: fake text"), "startup-failed", 1},
		{"unknown identifier", errorTestIdentified{id: "mystery"}, "startup-failed", 1},
		{"empty identifier", errorTestIdentified{id: ""}, "startup-failed", 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			gotID, gotCode := classifyError(c.err)
			if gotID != c.wantID || gotCode != c.wantCode {
				t.Errorf("classifyError(%v) = (%q, %d), want (%q, %d)", c.err, gotID, gotCode, c.wantID, c.wantCode)
			}
		})
	}
}
