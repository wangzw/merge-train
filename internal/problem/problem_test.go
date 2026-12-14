package problem_test

import (
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"testing"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/wangzw/merge-train/internal/problem"
)

// TestErrorErrorReturnsDetailOrStatusText checks that Error() prefers Detail and falls back to the status text.
func TestErrorErrorReturnsDetailOrStatusText(t *testing.T) {
	for _, c := range []struct {
		name string
		err  *problem.Error
		want string
	}{
		{"detail present", &problem.Error{Status: http.StatusConflict, Detail: "head moved"}, "head moved"},
		{"detail empty", &problem.Error{Status: http.StatusNotFound}, "Not Found"},
		{"detail empty without status text", &problem.Error{Status: 599}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			var err error = c.err
			if got := err.Error(); got != c.want {
				t.Errorf("Error() = %q, want %q", got, c.want)
			}
		})
	}
}

// TestErrorStatusCodeAndFailureInterface checks that *Error is a speedhttp.Failure returning its Status.
func TestErrorStatusCodeAndFailureInterface(t *testing.T) {
	var _ error = (*problem.Error)(nil)
	var _ speedhttp.Failure = (*problem.Error)(nil)

	for _, status := range []int{http.StatusBadRequest, http.StatusConflict, 599} {
		e := &problem.Error{Status: status}
		if got := e.StatusCode(); got != status {
			t.Errorf("StatusCode() = %d, want %d", got, status)
		}
	}
}

// TestErrorProblemCarriesFieldsAndCause checks that Problem() copies the fields and makes the *Error its Cause.
func TestErrorProblemCarriesFieldsAndCause(t *testing.T) {
	e := &problem.Error{
		Status: http.StatusConflict,
		Type:   problem.ProblemTypePrefix + "conflict",
		Title:  "Conflict",
		Detail: "next base changed",
	}
	p := e.Problem()
	if p.Status != e.Status || p.Type != e.Type || p.Title != e.Title || p.Detail != e.Detail {
		t.Errorf("Problem() = %+v, want fields of %+v", p, e)
	}
	if p.Instance != "" {
		t.Errorf("Problem().Instance = %q, want empty", p.Instance)
	}
	if p.Cause != e {
		t.Fatalf("Problem().Cause = %v, want the *Error itself", p.Cause)
	}
	var found *problem.Error
	if !errors.As(p.Cause, &found) || found != e {
		t.Errorf("errors.As on Problem().Cause did not find %+v, got %+v", e, found)
	}
}

// TestExtensionsAndHeadersReturnOriginalMaps checks that both accessors return the original maps through direct and wrapped errors.
func TestExtensionsAndHeadersReturnOriginalMaps(t *testing.T) {
	makeError := func() *problem.Error {
		return &problem.Error{
			Status:  http.StatusConflict,
			Ext:     problem.Extensions{"next_base": "abc123", "latest_cursor": 7},
			Headers: map[string]string{"Retry-After": "3"},
		}
	}

	for _, c := range []struct {
		name  string
		cause func(*problem.Error) error
	}{
		{"direct error", func(e *problem.Error) error { return e }},
		{"wrapped once", func(e *problem.Error) error { return fmt.Errorf("submit: %w", e) }},
		{"wrapped twice", func(e *problem.Error) error { return fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", e)) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := makeError()
			p := speedhttp.Problem{Status: e.Status, Cause: c.cause(e)}

			ext := problem.ExtensionsOf(p)
			if !reflect.DeepEqual(ext, e.Ext) {
				t.Fatalf("ExtensionsOf() = %v, want %v", ext, e.Ext)
			}
			ext["probe"] = true
			if _, ok := e.Ext["probe"]; !ok {
				t.Error("ExtensionsOf() returned a copy rather than the original map")
			}

			headers := problem.Headers(p)
			if !reflect.DeepEqual(headers, e.Headers) {
				t.Fatalf("Headers() = %v, want %v", headers, e.Headers)
			}
			headers["X-Probe"] = "yes"
			if _, ok := e.Headers["X-Probe"]; !ok {
				t.Error("Headers() returned a copy rather than the original map")
			}
		})
	}
}

// TestExtensionsAndHeadersReturnNilWithoutError checks that both accessors return nil without a non-nil *Error carrying a map.
func TestExtensionsAndHeadersReturnNilWithoutError(t *testing.T) {
	plain := &problem.Error{Ext: nil, Headers: nil}
	var typedNil *problem.Error
	for _, c := range []struct {
		name  string
		cause error
	}{
		{"nil cause", nil},
		{"ordinary error", errors.New("plain failure")},
		{"wrapped ordinary error", fmt.Errorf("outer: %w", errors.New("plain failure"))},
		{"error with nil maps", plain},
		{"wrapped error with nil maps", fmt.Errorf("outer: %w", plain)},
		{"typed nil error", typedNil},
		{"wrapped typed nil error", fmt.Errorf("outer: %w", typedNil)},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := speedhttp.Problem{Status: http.StatusInternalServerError, Cause: c.cause}
			if got := problem.ExtensionsOf(p); got != nil {
				t.Errorf("ExtensionsOf() = %v, want nil", got)
			}
			if got := problem.Headers(p); got != nil {
				t.Errorf("Headers() = %v, want nil", got)
			}
		})
	}
}

// TestConfigErrorFormatsExactly checks the character-for-character ConfigError format including empty fields.
func TestConfigErrorFormatsExactly(t *testing.T) {
	for _, c := range []struct {
		name string
		err  *problem.ConfigError
		want string
	}{
		{
			name: "all fields",
			err:  &problem.ConfigError{Key: "train.poll_interval", Value: "0s", Detail: "must be positive"},
			want: "config-error: train.poll_interval (0s): must be positive",
		},
		{
			name: "empty detail",
			err:  &problem.ConfigError{Key: "train.max_targets", Value: "0", Detail: ""},
			want: "config-error: train.max_targets (0): ",
		},
		{
			name: "empty value",
			err:  &problem.ConfigError{Key: "github.token", Value: "", Detail: "is required"},
			want: "config-error: github.token (): is required",
		},
		{
			name: "empty key",
			err:  &problem.ConfigError{Key: "", Value: "x", Detail: "unknown"},
			want: "config-error:  (x): unknown",
		},
		{
			name: "all fields empty",
			err:  &problem.ConfigError{},
			want: "config-error:  (): ",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			var err error = c.err
			if got := err.Error(); got != c.want {
				t.Errorf("Error() = %q, want %q", got, c.want)
			}
		})
	}
}

// TestProblemTypePrefix checks the problem type URN prefix.
func TestProblemTypePrefix(t *testing.T) {
	if problem.ProblemTypePrefix != "urn:merge-train:" {
		t.Errorf("ProblemTypePrefix = %q, want %q", problem.ProblemTypePrefix, "urn:merge-train:")
	}
}
