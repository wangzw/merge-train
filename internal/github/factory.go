package github

import (
	"net/http"
	"net/url"
	"time"

	"github.com/wangzw/merge-train/internal/metrics"
)

type factory struct {
	owner            string
	repo             string
	baseURL          string
	baseURLParsed    *url.URL
	apiVersion       string
	userAgent        string
	httpClient       *http.Client
	noRedirectClient *http.Client
	tokens           TokenSource
	now              func() time.Time
	after            func(time.Duration) <-chan time.Time
	requestTimeout   time.Duration
	cache            *etagCache
	gate             *gate
	recorder         metrics.Recorder
}

type clientView struct {
	factory *factory
	target  string
	tick    *tickCounter
}

// New builds a Factory that shares one HTTP client, ETag cache, rate-limit gate
// and global budget across all views. It returns an error when Owner, Repo,
// credentials, or BaseURL are invalid.
func New(cfg Config) (Factory, error) {
	resolved, err := resolveConfig(cfg)
	if err != nil {
		return nil, err
	}
	baseURLParsed, err := url.Parse(resolved.baseURL)
	if err != nil {
		return nil, err
	}
	f := &factory{
		owner:          resolved.owner,
		repo:           resolved.repo,
		baseURL:        resolved.baseURL,
		baseURLParsed:  baseURLParsed,
		apiVersion:     resolved.apiVersion,
		userAgent:      resolved.userAgent,
		httpClient:     resolved.httpClient,
		tokens:         resolved.tokenSource,
		now:            resolved.now,
		after:          resolved.after,
		requestTimeout: resolved.requestTimeout,
		cache:          newETagCache(resolved.etagCapacity, resolved.now),
		gate:           newGate(resolved.budget, resolved.now, resolved.after),
		recorder:       resolved.recorder,
	}
	noRedirect := *resolved.httpClient
	noRedirect.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	f.noRedirectClient = &noRedirect
	return f, nil
}

// View returns a Client bound to target with a fresh per-tick budget counter.
func (f *factory) View(target string) Client {
	return &clientView{
		factory: f,
		target:  target,
		tick:    newTickCounter(f.gate.perTick),
	}
}

var (
	_ Factory = (*factory)(nil)
	_ Client  = (*clientView)(nil)
)
