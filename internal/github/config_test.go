package github

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestConfigDefaults checks that New fills every zero Config field with the
// design defaults and builds the default connection pool.
func TestConfigDefaults(t *testing.T) {
	f, err := New(Config{
		Owner: " owner ",
		Repo:  " repo ",
		Token: " token-value ",
	})
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	fac, ok := f.(*factory)
	if !ok {
		t.Fatalf("New() returned %T, want *factory", f)
	}
	if fac.owner != "owner" || fac.repo != "repo" {
		t.Fatalf("owner/repo = %q/%q, want trimmed owner/repo", fac.owner, fac.repo)
	}
	if fac.baseURL != "https://api.github.com" {
		t.Fatalf("baseURL = %q, want default", fac.baseURL)
	}
	if fac.apiVersion != "2022-11-28" {
		t.Fatalf("apiVersion = %q, want 2022-11-28", fac.apiVersion)
	}
	if fac.userAgent != "merge-train" {
		t.Fatalf("userAgent = %q, want merge-train", fac.userAgent)
	}
	if fac.requestTimeout != 20*time.Second {
		t.Fatalf("requestTimeout = %v, want 20s", fac.requestTimeout)
	}
	if fac.gate.backoffMax != 20*time.Second {
		t.Fatalf("gate backoffMax = %v, want 20s", fac.gate.backoffMax)
	}
	if fac.cache.capacity != 512 {
		t.Fatalf("cache capacity = %d, want 512", fac.cache.capacity)
	}
	if fac.recorder != nil {
		t.Fatal("recorder = non-nil, want nil default")
	}
	if fac.httpClient == nil {
		t.Fatal("httpClient = nil, want default client")
	}
	transport, ok := fac.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("default transport = %T, want *http.Transport", fac.httpClient.Transport)
	}
	if transport.MaxIdleConns != 64 {
		t.Errorf("MaxIdleConns = %d, want 64", transport.MaxIdleConns)
	}
	if transport.MaxIdleConnsPerHost != 32 {
		t.Errorf("MaxIdleConnsPerHost = %d, want 32", transport.MaxIdleConnsPerHost)
	}
	if transport.IdleConnTimeout != 90*time.Second {
		t.Errorf("IdleConnTimeout = %v, want 90s", transport.IdleConnTimeout)
	}
	if transport.TLSHandshakeTimeout != 10*time.Second {
		t.Errorf("TLSHandshakeTimeout = %v, want 10s", transport.TLSHandshakeTimeout)
	}
	if transport.ResponseHeaderTimeout != 15*time.Second {
		t.Errorf("ResponseHeaderTimeout = %v, want 15s", transport.ResponseHeaderTimeout)
	}
	if fac.now == nil {
		t.Fatal("Now = nil, want time.Now")
	}
	before := time.Now()
	got := fac.now()
	after := time.Now()
	if got.Before(before) || got.After(after) {
		t.Fatalf("Now() = %v, want between %v and %v", got, before, after)
	}
	if fac.after == nil {
		t.Fatal("After = nil, want time.After")
	}
	select {
	case <-fac.after(0):
	case <-time.After(time.Second):
		t.Fatal("default After(0) did not deliver a value")
	}
	tok, err := fac.tokens.Token(context.Background())
	if err != nil || tok != "token-value" {
		t.Fatalf("token source = (%q, %v), want (token-value, nil)", tok, err)
	}
}

// TestConfigValidation checks required fields and invalid base URLs are
// rejected while a TokenSource alone satisfies credentials.
func TestConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{"missing owner", Config{Repo: "repo", Token: "tok"}},
		{"blank owner", Config{Owner: "   ", Repo: "repo", Token: "tok"}},
		{"missing repo", Config{Owner: "owner", Token: "tok"}},
		{"missing token", Config{Owner: "owner", Repo: "repo"}},
		{"blank token", Config{Owner: "owner", Repo: "repo", Token: "  "}},
		{"bad url syntax", Config{Owner: "owner", Repo: "repo", Token: "tok", BaseURL: "://bad"}},
		{"missing scheme", Config{Owner: "owner", Repo: "repo", Token: "tok", BaseURL: "api.github.com"}},
		{"unsupported scheme", Config{Owner: "owner", Repo: "repo", Token: "tok", BaseURL: "ftp://example.com"}},
		{"missing host", Config{Owner: "owner", Repo: "repo", Token: "tok", BaseURL: "https://"}},
		{"query in base", Config{Owner: "owner", Repo: "repo", Token: "tok", BaseURL: "https://example.com/api?x=1"}},
		{"fragment in base", Config{Owner: "owner", Repo: "repo", Token: "tok", BaseURL: "https://example.com/api#frag"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.cfg); err == nil {
				t.Fatal("New() error = nil, want error")
			}
		})
	}

	if _, err := New(Config{
		Owner: "owner",
		Repo:  "repo",
		TokenSource: pipeTestTokenSourceFunc(func(context.Context) (string, error) {
			return "tok", nil
		}),
	}); err != nil {
		t.Fatalf("New() with TokenSource only error = %v, want nil", err)
	}
}

// TestConfigBaseURLPrefix checks trailing slashes are stripped and a GitHub
// Enterprise path prefix is preserved on requests.
func TestConfigBaseURLPrefix(t *testing.T) {
	var seenPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(srv.Close)

	f, err := New(Config{
		Owner:      "owner",
		Repo:       "repo",
		Token:      "tok",
		BaseURL:    srv.URL + "/api/v3///",
		HTTPClient: &http.Client{},
	})
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	fac := f.(*factory)
	if fac.baseURL != srv.URL+"/api/v3" {
		t.Fatalf("baseURL = %q, want %q", fac.baseURL, srv.URL+"/api/v3")
	}
	view := fac.View("main").(*clientView)
	var out map[string]bool
	if err := view.getJSON(context.Background(), "BranchHead", "/repos/owner/repo/ping", nil, false, &out); err != nil {
		t.Fatalf("getJSON() error = %v, want nil", err)
	}
	if seenPath != "/api/v3/repos/owner/repo/ping" {
		t.Fatalf("request path = %q, want Enterprise prefix preserved", seenPath)
	}
	if !out["ok"] {
		t.Fatalf("decoded body = %v, want ok=true", out)
	}
}

// TestNewHTTPClientInjectionUnchanged checks an injected HTTPClient and its
// transport are used as-is and never mutated.
func TestNewHTTPClientInjectionUnchanged(t *testing.T) {
	transport := &http.Transport{MaxIdleConns: 3, MaxIdleConnsPerHost: 2}
	redirect := func(*http.Request, []*http.Request) error { return nil }
	client := &http.Client{
		Transport:     transport,
		Timeout:       7 * time.Second,
		CheckRedirect: redirect,
	}
	f, err := New(Config{
		Owner:      "owner",
		Repo:       "repo",
		Token:      "tok",
		HTTPClient: client,
	})
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	fac := f.(*factory)
	if fac.httpClient != client {
		t.Fatal("factory did not use the injected HTTPClient")
	}
	if client.Transport != transport {
		t.Fatal("injected client Transport changed")
	}
	if client.Timeout != 7*time.Second {
		t.Fatalf("injected client Timeout = %v, want 7s", client.Timeout)
	}
	if client.CheckRedirect == nil {
		t.Fatal("injected client CheckRedirect was cleared")
	}
	if err := client.CheckRedirect(nil, nil); err != nil {
		t.Fatalf("injected CheckRedirect changed: returned %v", err)
	}
	if transport.MaxIdleConns != 3 || transport.MaxIdleConnsPerHost != 2 || transport.ResponseHeaderTimeout != 0 {
		t.Fatalf("injected transport was modified: %+v", transport)
	}
	if fac.noRedirectClient == client {
		t.Fatal("noRedirectClient aliases injected HTTPClient")
	}
	if fac.noRedirectClient.Transport != transport {
		t.Fatal("noRedirectClient does not share the injected transport")
	}
	if err := fac.noRedirectClient.CheckRedirect(nil, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Fatalf("noRedirectClient CheckRedirect error = %v, want ErrUseLastResponse", err)
	}
}

// TestNewAppliesCustomSettings checks explicit Config values override every
// default.
func TestNewAppliesCustomSettings(t *testing.T) {
	now := func() time.Time { return time.Unix(1700000000, 0) }
	after := func(time.Duration) <-chan time.Time {
		ch := make(chan time.Time, 1)
		ch <- now()
		return ch
	}
	rec := &pipeTestRecorder{}
	f, err := New(Config{
		Owner:          "owner",
		Repo:           "repo",
		BaseURL:        "https://ghe.example/api/v3/",
		TokenSource:    pipeTestTokenSourceFunc(func(context.Context) (string, error) { return "tok", nil }),
		APIVersion:     "2099-01-01",
		UserAgent:      "custom-agent",
		Now:            now,
		After:          after,
		RequestTimeout: 7 * time.Second,
		BackoffMax:     9 * time.Second,
		ETagCapacity:   17,
		Recorder:       rec,
	})
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	fac := f.(*factory)
	if fac.baseURL != "https://ghe.example/api/v3" {
		t.Fatalf("baseURL = %q, want prefix without trailing slash", fac.baseURL)
	}
	if fac.apiVersion != "2099-01-01" || fac.userAgent != "custom-agent" {
		t.Fatalf("apiVersion/userAgent = %q/%q, want custom values", fac.apiVersion, fac.userAgent)
	}
	if fac.requestTimeout != 7*time.Second {
		t.Fatalf("requestTimeout = %v, want 7s", fac.requestTimeout)
	}
	if fac.gate.backoffMax != 9*time.Second {
		t.Fatalf("gate backoffMax = %v, want 9s", fac.gate.backoffMax)
	}
	if fac.cache.capacity != 17 {
		t.Fatalf("cache capacity = %d, want 17", fac.cache.capacity)
	}
	if fac.recorder != rec {
		t.Fatal("recorder was not stored")
	}
	if got := fac.now(); !got.Equal(time.Unix(1700000000, 0)) {
		t.Fatalf("Now() = %v, want injected time", got)
	}
	select {
	case <-fac.after(time.Second):
	default:
		t.Fatal("injected After did not deliver immediately")
	}
}
