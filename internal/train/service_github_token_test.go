package train

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/merge-train/internal/problem"
)

// TestNewGitHubTokenPriority checks Options.GitHubToken takes precedence over MERGE_TRAIN_GITHUB_TOKEN and a whitespace option falls back to the environment.
func TestNewGitHubTokenPriority(t *testing.T) {
	const (
		optionToken = "option-token"
		envToken    = "env-token"
	)
	cases := []struct {
		name        string
		optionToken string
		wantSource  string
		wantToken   string
	}{
		{name: "option token overrides environment", optionToken: optionToken, wantSource: "option", wantToken: optionToken},
		{name: "whitespace option uses environment", optionToken: " \t ", wantSource: "environment", wantToken: envToken},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(githubTokenEnv, envToken)
			requests := make(chan string, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests <- r.Header.Get("Authorization")
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"object":{"sha":"abc123"}}`))
			}))
			t.Cleanup(server.Close)

			cfg := validConfigForTest()
			cfg.GitHub.Owner = "example"
			cfg.GitHub.Repo = "project"
			cfg.GitHub.BaseURL = server.URL
			svc, err := New(Options{Config: cfg, GitHubToken: tc.optionToken})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			head, err := svc.githubFor(cfg.DefaultTarget).BranchHead(context.Background(), cfg.DefaultTarget)
			if err != nil {
				t.Fatalf("BranchHead() error = %v", err)
			}
			if head != "abc123" {
				t.Errorf("BranchHead() = %q, want abc123", head)
			}
			select {
			case got := <-requests:
				if got != "Bearer "+tc.wantToken {
					t.Errorf("Authorization header did not carry the %s token", tc.wantSource)
				}
			default:
				t.Fatal("BranchHead() did not reach the test server")
			}
		})
	}
}

// TestNewMissingGitHubTokenReturnsConfigError checks New reports an unwrapped ConfigError before building the GitHub client when no token is available.
func TestNewMissingGitHubTokenReturnsConfigError(t *testing.T) {
	cases := []struct {
		name        string
		unsetEnv    bool
		envToken    string
		optionToken string
	}{
		{name: "environment unset", unsetEnv: true},
		{name: "environment empty", envToken: ""},
		{name: "environment whitespace", envToken: " \t\n "},
		{name: "option whitespace", unsetEnv: true, optionToken: " \t "},
	}
	wantPrefix := "config-error: MERGE_TRAIN_GITHUB_TOKEN (empty): "
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.unsetEnv {
				t.Setenv(githubTokenEnv, "")
				if err := os.Unsetenv(githubTokenEnv); err != nil {
					t.Fatalf("unsetting %s: %v", githubTokenEnv, err)
				}
			} else {
				t.Setenv(githubTokenEnv, tc.envToken)
			}
			cfg := validConfigForTest()
			cfg.GitHub.Owner = "example"
			cfg.GitHub.Repo = "project"
			svc, err := New(Options{Config: cfg, GitHubToken: tc.optionToken})
			if svc != nil {
				t.Errorf("New() service = %v, want nil", svc)
			}
			if err == nil {
				t.Fatal("New() error = nil, want *problem.ConfigError")
			}
			configErr, ok := err.(*problem.ConfigError)
			if !ok {
				var target *problem.ConfigError
				if errors.As(err, &target) {
					t.Fatalf("New() error type = %T, want unwrapped *problem.ConfigError", err)
				}
				t.Fatalf("New() error = %T %v, want *problem.ConfigError", err, err)
			}
			if configErr.Key != githubTokenEnv {
				t.Errorf("ConfigError.Key = %q, want %q", configErr.Key, githubTokenEnv)
			}
			if configErr.Value != "empty" {
				t.Errorf("ConfigError.Value = %q, want empty", configErr.Value)
			}
			orderedFragments := []string{
				"serve requires a GitHub token",
				"MERGE_TRAIN_GITHUB_TOKEN in the serve process environment",
				"under systemd",
				"~/.config/merge-train/github.env",
				"EnvironmentFile",
				"systemd user manager environment",
			}
			previous := -1
			for _, fragment := range orderedFragments {
				index := strings.Index(configErr.Detail, fragment)
				if index < 0 {
					t.Errorf("ConfigError.Detail = %q, want fragment %q", configErr.Detail, fragment)
					continue
				}
				if index <= previous {
					t.Errorf("ConfigError.Detail = %q, want fragment %q after the previous fragment", configErr.Detail, fragment)
				}
				previous = index
			}
			if !strings.HasPrefix(err.Error(), wantPrefix) {
				t.Errorf("error = %q, want prefix %q", err.Error(), wantPrefix)
			}
			for _, token := range []string{tc.envToken, tc.optionToken} {
				if token != "" && strings.Contains(err.Error(), token) {
					t.Errorf("error = %q, want no echo of token %q", err.Error(), token)
				}
			}
		})
	}
}
