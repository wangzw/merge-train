package github

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/wangzw/merge-train/internal/metrics"
)

const (
	defaultBaseURL        = "https://api.github.com"
	defaultAPIVersion     = "2022-11-28"
	defaultUserAgent      = "merge-train"
	defaultRequestTimeout = 20 * time.Second
	defaultETagCapacity   = 512
)

// Config configures a GitHub client Factory.
type Config struct {
	// Owner is the repository owner; required.
	Owner string
	// Repo is the repository name; required.
	Repo string
	// BaseURL is the GitHub REST root; empty uses https://api.github.com.
	BaseURL string
	// Token is the bearer token used when TokenSource is nil.
	Token string
	// TokenSource supplies a fresh token for each request; nil uses Token.
	TokenSource TokenSource
	// APIVersion is sent as X-GitHub-Api-Version; empty uses 2022-11-28.
	APIVersion string
	// UserAgent is sent as User-Agent; empty uses merge-train.
	UserAgent string
	// HTTPClient is the HTTP client to use; nil builds one with the design connection pool.
	HTTPClient *http.Client
	// Now returns the current time; nil uses time.Now.
	Now func() time.Time
	// After waits for a duration; nil uses time.After.
	After func(time.Duration) <-chan time.Time
	// RequestTimeout bounds a single HTTP request; zero or negative uses 20s.
	RequestTimeout time.Duration
	// BackoffMax caps exponential backoff; zero or negative uses 20s.
	BackoffMax time.Duration
	// Budget configures the shared request budget; zero value uses the design defaults.
	Budget Budget
	// ETagCapacity limits cached ETag entries; zero or negative uses 512.
	ETagCapacity int
	// Recorder receives request duration histograms; nil skips recording.
	Recorder metrics.Recorder
}

type fixedTokenSource struct {
	token string
}

func (s fixedTokenSource) Token(context.Context) (string, error) {
	return s.token, nil
}

type resolvedConfig struct {
	owner          string
	repo           string
	baseURL        string
	tokenSource    TokenSource
	apiVersion     string
	userAgent      string
	httpClient     *http.Client
	now            func() time.Time
	after          func(time.Duration) <-chan time.Time
	requestTimeout time.Duration
	backoffMax     time.Duration
	budget         Budget
	etagCapacity   int
	recorder       metrics.Recorder
}

func resolveConfig(cfg Config) (resolvedConfig, error) {
	owner := strings.TrimSpace(cfg.Owner)
	if owner == "" {
		return resolvedConfig{}, errors.New("github: Owner is required")
	}
	repo := strings.TrimSpace(cfg.Repo)
	if repo == "" {
		return resolvedConfig{}, errors.New("github: Repo is required")
	}
	baseURL, err := resolveBaseURL(cfg.BaseURL)
	if err != nil {
		return resolvedConfig{}, err
	}
	tokenSource := cfg.TokenSource
	if tokenSource == nil {
		token := strings.TrimSpace(cfg.Token)
		if token == "" {
			return resolvedConfig{}, errors.New("github: Token or TokenSource is required")
		}
		tokenSource = fixedTokenSource{token: token}
	}
	apiVersion := strings.TrimSpace(cfg.APIVersion)
	if apiVersion == "" {
		apiVersion = defaultAPIVersion
	}
	userAgent := strings.TrimSpace(cfg.UserAgent)
	if userAgent == "" {
		userAgent = defaultUserAgent
	}
	requestTimeout := cfg.RequestTimeout
	if requestTimeout <= 0 {
		requestTimeout = defaultRequestTimeout
	}
	backoffMax := cfg.BackoffMax
	if backoffMax <= 0 {
		backoffMax = cfg.Budget.backoffMax
	}
	if backoffMax <= 0 {
		backoffMax = defaultBackoffMax
	}
	etagCapacity := cfg.ETagCapacity
	if etagCapacity <= 0 {
		etagCapacity = defaultETagCapacity
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	after := cfg.After
	if after == nil {
		after = time.After
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = defaultHTTPClient()
	}
	budget := cfg.Budget
	budget.backoffMax = backoffMax
	return resolvedConfig{
		owner:          owner,
		repo:           repo,
		baseURL:        baseURL,
		tokenSource:    tokenSource,
		apiVersion:     apiVersion,
		userAgent:      userAgent,
		httpClient:     httpClient,
		now:            now,
		after:          after,
		requestTimeout: requestTimeout,
		backoffMax:     backoffMax,
		budget:         budget,
		etagCapacity:   etagCapacity,
		recorder:       cfg.Recorder,
	}, nil
}

func resolveBaseURL(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		raw = defaultBaseURL
	}
	raw = strings.TrimRight(raw, "/")
	parsed, err := url.Parse(raw)
	if err != nil ||
		parsed.Opaque != "" ||
		parsed.Host == "" ||
		parsed.Hostname() == "" ||
		(!strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https")) ||
		parsed.RawQuery != "" ||
		parsed.Fragment != "" {
		return "", errors.New("github: invalid BaseURL")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	parsed.RawPath = ""
	return parsed.String(), nil
}

func defaultHTTPClient() *http.Client {
	base, ok := http.DefaultTransport.(*http.Transport)
	var transport *http.Transport
	if ok {
		transport = base.Clone()
	} else {
		transport = &http.Transport{Proxy: http.ProxyFromEnvironment}
	}
	transport.MaxIdleConns = 64
	transport.MaxIdleConnsPerHost = 32
	transport.IdleConnTimeout = 90 * time.Second
	transport.TLSHandshakeTimeout = 10 * time.Second
	transport.ResponseHeaderTimeout = 15 * time.Second
	return &http.Client{Transport: transport}
}
