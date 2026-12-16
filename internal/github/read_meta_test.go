package github

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"
)

type metaTestClock struct {
	now time.Time
}

func newMetaTestClock() *metaTestClock {
	return &metaTestClock{now: time.Unix(1700000000, 0)}
}

func (c *metaTestClock) Now() time.Time {
	return c.now
}

func (c *metaTestClock) Advance(d time.Duration) {
	c.now = c.now.Add(d)
}

type metaTestRequest struct {
	method      string
	path        string
	query       string
	ifNoneMatch string
}

type metaTestHarness struct {
	server  *httptest.Server
	factory *factory
	view    *clientView

	mu       sync.Mutex
	requests []metaTestRequest
}

func newMetaTestHarness(t *testing.T, handler http.HandlerFunc, mutate func(*Config)) *metaTestHarness {
	t.Helper()
	h := &metaTestHarness{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		record := metaTestRequest{
			method:      r.Method,
			path:        r.URL.Path,
			query:       r.URL.RawQuery,
			ifNoneMatch: r.Header.Get("If-None-Match"),
		}
		h.mu.Lock()
		h.requests = append(h.requests, record)
		h.mu.Unlock()
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	clock := newMetaTestClock()
	cfg := Config{
		Owner:   "owner",
		Repo:    "repo",
		BaseURL: server.URL,
		Token:   "meta-secret-token",
		Now:     clock.Now,
		After: func(d time.Duration) <-chan time.Time {
			clock.Advance(d)
			ch := make(chan time.Time, 1)
			ch <- clock.Now()
			return ch
		},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	f, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	fac, ok := f.(*factory)
	if !ok {
		t.Fatalf("New() returned %T, want *factory", f)
	}
	view, ok := fac.View("main").(*clientView)
	if !ok {
		t.Fatalf("View() returned %T, want *clientView", fac.View("main"))
	}
	h.server = server
	h.factory = fac
	h.view = view
	return h
}

func (h *metaTestHarness) requestsSnapshot() []metaTestRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]metaTestRequest(nil), h.requests...)
}

func metaTestWriteJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func metaTestProtectionPath(branch string) string {
	return "/repos/owner/repo/branches/" + branch + "/protection"
}

func metaTestRulesetPath(branch string) string {
	return "/repos/owner/repo/rules/branches/" + branch
}

// TestRequiredChecksMergeAndSources checks protection and ruleset merging, app identity mapping, All, and Sources ordering.
func TestRequiredChecksMergeAndSources(t *testing.T) {
	tests := []struct {
		name             string
		branch           string
		protectionStatus int
		protectionBody   string
		rulesetStatus    int
		rulesetBody      string
		want             RequiredChecks
	}{
		{
			name:             "protection only with legacy contexts",
			branch:           "main",
			protectionStatus: http.StatusOK,
			protectionBody:   `{"required_status_checks":{"contexts":["legacy-a","legacy-b"]}}`,
			rulesetStatus:    http.StatusNotFound,
			rulesetBody:      `{"message":"Not Found"}`,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "legacy-a"}, {Context: "legacy-b"}},
				Sources: []string{"branch_protection"},
			},
		},
		{
			name:             "protection missing continues to ruleset only",
			branch:           "main",
			protectionStatus: http.StatusNotFound,
			protectionBody:   `{"message":"Branch not protected"}`,
			rulesetStatus:    http.StatusOK,
			rulesetBody: `{"rules":[
				{"type":"creation","parameters":{}},
				{"type":"required_status_checks","parameters":{"required_status_checks":[
					{"context":"ci/test","integration_id":15368},
					{"context":"lint","integration_id":0},
					{"context":"any","integration_id":null}
				]}}
			]}`,
			want: RequiredChecks{
				Checks: []RequiredCheck{
					{Context: "ci/test", AppID: 15368},
					{Context: "lint"},
					{Context: "any"},
				},
				Sources: []string{"ruleset"},
			},
		},
		{
			name:             "union deduplicates and keeps source order",
			branch:           "main",
			protectionStatus: http.StatusOK,
			protectionBody: `{"required_status_checks":{"checks":[
				{"context":"unit","app_id":123},
				{"context":"lint","app_id":null},
				{"context":"shared","app_id":-1},
				{"context":"zero","app_id":0}
			]}}`,
			rulesetStatus: http.StatusOK,
			rulesetBody: `[
				{"type":"creation","parameters":{}},
				{"type":"required_status_checks","parameters":{"required_status_checks":[
					{"context":"lint","integration_id":0},
					{"context":"build","integration_id":456},
					{"context":"unit","integration_id":123},
					{"context":"shared","integration_id":0}
				]}}
			]`,
			want: RequiredChecks{
				Checks: []RequiredCheck{
					{Context: "unit", AppID: 123},
					{Context: "lint"},
					{Context: "shared"},
					{Context: "zero"},
					{Context: "build", AppID: 456},
				},
				Sources: []string{"branch_protection", "ruleset"},
			},
		},
		{
			name:             "both sources absent",
			branch:           "main",
			protectionStatus: http.StatusNotFound,
			protectionBody:   `{"message":"Not Found"}`,
			rulesetStatus:    http.StatusNotFound,
			rulesetBody:      `{"message":"Not Found"}`,
			want:             RequiredChecks{All: true},
		},
		{
			name:             "both sources declare no checks",
			branch:           "main",
			protectionStatus: http.StatusOK,
			protectionBody:   `{"required_status_checks":{}}`,
			rulesetStatus:    http.StatusOK,
			rulesetBody:      `[]`,
			want:             RequiredChecks{All: true},
		},
		{
			name:             "empty protection lets ruleset contribute",
			branch:           "main",
			protectionStatus: http.StatusOK,
			protectionBody:   `{"required_status_checks":{"checks":[]}}`,
			rulesetStatus:    http.StatusOK,
			rulesetBody: `[{"type":"required_status_checks","parameters":{"required_status_checks":[
				{"context":"unit","integration_id":0}
			]}}]`,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "unit"}},
				Sources: []string{"ruleset"},
			},
		},
		{
			name:             "protection plan limit continues to ruleset only",
			branch:           "main",
			protectionStatus: http.StatusForbidden,
			protectionBody:   `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature."}`,
			rulesetStatus:    http.StatusOK,
			rulesetBody: `[{"type":"required_status_checks","parameters":{"required_status_checks":[
				{"context":"lint","integration_id":0}
			]}}]`,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "lint"}},
				Sources: []string{"ruleset"},
			},
		},
		{
			name:             "ruleset plan limit keeps protection checks",
			branch:           "main",
			protectionStatus: http.StatusOK,
			protectionBody:   `{"required_status_checks":{"checks":[{"context":"unit","app_id":7}]}}`,
			rulesetStatus:    http.StatusForbidden,
			rulesetBody:      `{"message":"Make this repository public to enable this feature."}`,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "unit", AppID: 7}},
				Sources: []string{"branch_protection"},
			},
		},
		{
			name:             "protection plan limit with ruleset absent returns all",
			branch:           "main",
			protectionStatus: http.StatusForbidden,
			protectionBody:   `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature."}`,
			rulesetStatus:    http.StatusNotFound,
			rulesetBody:      `{"message":"Not Found"}`,
			want:             RequiredChecks{All: true},
		},
		{
			name:             "ruleset plan limit with protection empty returns all",
			branch:           "main",
			protectionStatus: http.StatusOK,
			protectionBody:   `{"required_status_checks":{}}`,
			rulesetStatus:    http.StatusForbidden,
			rulesetBody:      `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature."}`,
			want:             RequiredChecks{All: true},
		},
		{
			name:             "protection plan limit with normalized whitespace continues to ruleset only",
			branch:           "main",
			protectionStatus: http.StatusForbidden,
			protectionBody:   `{"message":"  Upgrade to GitHub Pro or\n\tmake this repository public to enable this feature.  "}`,
			rulesetStatus:    http.StatusOK,
			rulesetBody: `[{"type":"required_status_checks","parameters":{"required_status_checks":[
				{"context":"lint","integration_id":0}
			]}}]`,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "lint"}},
				Sources: []string{"ruleset"},
			},
		},
		{
			name:             "public plan limit with normalized whitespace and no period continues to ruleset only",
			branch:           "main",
			protectionStatus: http.StatusForbidden,
			protectionBody:   `{"message":"   Make this repository\n\tpublic to enable this feature   "}`,
			rulesetStatus:    http.StatusOK,
			rulesetBody: `[{"type":"required_status_checks","parameters":{"required_status_checks":[
				{"context":"unit","integration_id":0}
			]}}]`,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "unit"}},
				Sources: []string{"ruleset"},
			},
		},
		{
			name:             "both sources plan limited returns all",
			branch:           "main",
			protectionStatus: http.StatusForbidden,
			protectionBody:   `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature."}`,
			rulesetStatus:    http.StatusForbidden,
			rulesetBody:      `{"message":"MAKE THIS REPOSITORY PUBLIC TO ENABLE THIS FEATURE"}`,
			want:             RequiredChecks{All: true},
		},
		{
			name:             "slash branch keeps path separators",
			branch:           "release/v1",
			protectionStatus: http.StatusOK,
			protectionBody:   `{"required_status_checks":{"checks":[{"context":"unit","app_id":7}]}}`,
			rulesetStatus:    http.StatusNotFound,
			rulesetBody:      `{"message":"Not Found"}`,
			want: RequiredChecks{
				Checks:  []RequiredCheck{{Context: "unit", AppID: 7}},
				Sources: []string{"branch_protection"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			protectionPath := metaTestProtectionPath(tt.branch)
			rulesetPath := metaTestRulesetPath(tt.branch)
			h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case protectionPath:
					metaTestWriteJSON(w, tt.protectionStatus, tt.protectionBody)
				case rulesetPath:
					metaTestWriteJSON(w, tt.rulesetStatus, tt.rulesetBody)
				default:
					metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				}
			}, nil)

			got, err := h.view.RequiredChecks(context.Background(), tt.branch)
			if err != nil {
				t.Fatalf("RequiredChecks() error = %v, want nil", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("RequiredChecks() = %#v; want %#v", got, tt.want)
			}

			reqs := h.requestsSnapshot()
			if len(reqs) != 2 {
				t.Fatalf("requests = %d, want 2", len(reqs))
			}
			if reqs[0].method != http.MethodGet || reqs[0].path != protectionPath || reqs[0].query != "" {
				t.Fatalf("request[0] = %+v; want GET %s with empty query", reqs[0], protectionPath)
			}
			if reqs[1].method != http.MethodGet || reqs[1].path != rulesetPath || reqs[1].query != "" {
				t.Fatalf("request[1] = %+v; want GET %s with empty query", reqs[1], rulesetPath)
			}
		})
	}
}

// TestRequiredChecksErrors checks protection and ruleset error propagation and 404 handling.
func TestRequiredChecksErrors(t *testing.T) {
	protectionPath := metaTestProtectionPath("main")
	rulesetPath := metaTestRulesetPath("main")

	t.Run("protection 403 returns auth without ruleset request", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				metaTestWriteJSON(w, http.StatusForbidden, `{"message":"Resource not accessible by integration"}`)
			case rulesetPath:
				metaTestWriteJSON(w, http.StatusOK, `[]`)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)

		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err == nil {
			t.Fatal("RequiredChecks() error = nil, want auth error")
		}
		kind, ok := KindOf(err)
		if !ok || kind != Auth {
			t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, Auth)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusForbidden {
			t.Fatalf("error = %#v; want status 403", err)
		}
		if !reflect.DeepEqual(got, RequiredChecks{}) {
			t.Fatalf("RequiredChecks() = %#v; want zero value", got)
		}
		reqs := h.requestsSnapshot()
		if len(reqs) != 1 || reqs[0].path != protectionPath {
			t.Fatalf("requests = %+v; want only protection request", reqs)
		}
	})

	t.Run("ruleset 403 returns auth without partial checks", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				metaTestWriteJSON(w, http.StatusOK, `{"required_status_checks":{"checks":[{"context":"unit","app_id":5}]}}`)
			case rulesetPath:
				metaTestWriteJSON(w, http.StatusForbidden, `{"message":"Resource not accessible by integration"}`)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)

		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err == nil {
			t.Fatal("RequiredChecks() error = nil, want auth error")
		}
		kind, ok := KindOf(err)
		if !ok || kind != Auth {
			t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, Auth)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusForbidden {
			t.Fatalf("error = %#v; want status 403", err)
		}
		if !reflect.DeepEqual(got, RequiredChecks{}) {
			t.Fatalf("RequiredChecks() = %#v; want zero value without partial sources", got)
		}
		reqs := h.requestsSnapshot()
		if len(reqs) != 2 || reqs[0].path != protectionPath || reqs[1].path != rulesetPath {
			t.Fatalf("requests = %+v; want protection then ruleset", reqs)
		}
	})

	t.Run("malformed protection body skips ruleset", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				metaTestWriteJSON(w, http.StatusOK, `{"required_status_checks":`)
			case rulesetPath:
				metaTestWriteJSON(w, http.StatusOK, `[]`)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)

		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err == nil {
			t.Fatal("RequiredChecks() error = nil, want decode error")
		}
		kind, ok := KindOf(err)
		if !ok || kind != GitHub {
			t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, GitHub)
		}
		if !reflect.DeepEqual(got, RequiredChecks{}) {
			t.Fatalf("RequiredChecks() = %#v; want zero value", got)
		}
		reqs := h.requestsSnapshot()
		if len(reqs) != 1 || reqs[0].path != protectionPath {
			t.Fatalf("requests = %+v; want only protection request", reqs)
		}
	})
}

// TestRequiredChecksPlanLimitForbidden checks plan-limited 403 handling, error priority, and fail-closed classification.
func TestRequiredChecksPlanLimitForbidden(t *testing.T) {
	protectionPath := metaTestProtectionPath("main")
	rulesetPath := metaTestRulesetPath("main")
	const planMessage = `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature."}`

	t.Run("protection plan limit and ruleset auth returns auth", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				metaTestWriteJSON(w, http.StatusForbidden, planMessage)
			case rulesetPath:
				metaTestWriteJSON(w, http.StatusForbidden, `{"message":"Resource not accessible by integration"}`)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)

		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err == nil {
			t.Fatal("RequiredChecks() error = nil, want auth error from ruleset")
		}
		kind, ok := KindOf(err)
		if !ok || kind != Auth {
			t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, Auth)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusForbidden {
			t.Fatalf("error = %#v; want status 403", err)
		}
		if !reflect.DeepEqual(got, RequiredChecks{}) {
			t.Fatalf("RequiredChecks() = %#v; want zero value", got)
		}
		reqs := h.requestsSnapshot()
		if len(reqs) != 2 || reqs[0].path != protectionPath || reqs[1].path != rulesetPath {
			t.Fatalf("requests = %+v; want protection then ruleset", reqs)
		}
	})

	t.Run("protection plan limit and ruleset decode error returns decode error", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				metaTestWriteJSON(w, http.StatusForbidden, planMessage)
			case rulesetPath:
				metaTestWriteJSON(w, http.StatusOK, `[`)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)

		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err == nil {
			t.Fatal("RequiredChecks() error = nil, want decode error from ruleset")
		}
		kind, ok := KindOf(err)
		if !ok || kind != GitHub {
			t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, GitHub)
		}
		if !reflect.DeepEqual(got, RequiredChecks{}) {
			t.Fatalf("RequiredChecks() = %#v; want zero value", got)
		}
		reqs := h.requestsSnapshot()
		if len(reqs) != 2 || reqs[0].path != protectionPath || reqs[1].path != rulesetPath {
			t.Fatalf("requests = %+v; want protection then ruleset", reqs)
		}
	})

	t.Run("protection retry-after rate limit wins over plan message", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				w.Header().Set("Retry-After", "30")
				metaTestWriteJSON(w, http.StatusForbidden, planMessage)
			case rulesetPath:
				metaTestWriteJSON(w, http.StatusOK, `[]`)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)

		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err == nil {
			t.Fatal("RequiredChecks() error = nil, want rate-limited error")
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Kind != RateLimited || apiErr.Status != http.StatusForbidden || apiErr.RetryAfter != 30*time.Second {
			t.Fatalf("error = %#v; want 403 rate-limited with retry after 30s", err)
		}
		if !reflect.DeepEqual(got, RequiredChecks{}) {
			t.Fatalf("RequiredChecks() = %#v; want zero value", got)
		}
		reqs := h.requestsSnapshot()
		if len(reqs) != 1 || reqs[0].path != protectionPath {
			t.Fatalf("requests = %+v; want only protection request", reqs)
		}
	})

	t.Run("ruleset primary rate limit wins over plan message", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				metaTestWriteJSON(w, http.StatusForbidden, planMessage)
			case rulesetPath:
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.Header().Set("X-RateLimit-Reset", "1700000030")
				metaTestWriteJSON(w, http.StatusForbidden, planMessage)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)

		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err == nil {
			t.Fatal("RequiredChecks() error = nil, want rate-limited error")
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Kind != RateLimited || apiErr.Status != http.StatusForbidden || !apiErr.ResetAt.Equal(time.Unix(1700000030, 0)) {
			t.Fatalf("error = %#v; want 403 primary rate-limited with reset 1700000030", err)
		}
		if !reflect.DeepEqual(got, RequiredChecks{}) {
			t.Fatalf("RequiredChecks() = %#v; want zero value", got)
		}
		reqs := h.requestsSnapshot()
		if len(reqs) != 2 || reqs[0].path != protectionPath || reqs[1].path != rulesetPath {
			t.Fatalf("requests = %+v; want protection then ruleset", reqs)
		}
	})

	t.Run("protection marker wins over plan message", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case protectionPath:
				metaTestWriteJSON(w, http.StatusForbidden,
					`{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature. Repository rule violations found","errors":[{"resource":"RepositoryRule","code":"rule_violation","message":"protected branch"}]}`)
			case rulesetPath:
				metaTestWriteJSON(w, http.StatusOK, `[]`)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)

		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err == nil {
			t.Fatal("RequiredChecks() error = nil, want branch-protected error")
		}
		kind, ok := KindOf(err)
		if !ok || kind != BranchProtected {
			t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, BranchProtected)
		}
		if !reflect.DeepEqual(got, RequiredChecks{}) {
			t.Fatalf("RequiredChecks() = %#v; want zero value", got)
		}
		reqs := h.requestsSnapshot()
		if len(reqs) != 1 || reqs[0].path != protectionPath {
			t.Fatalf("requests = %+v; want only protection request", reqs)
		}
	})

	t.Run("non-403 status with plan message stays an error", func(t *testing.T) {
		tests := []struct {
			name     string
			status   int
			wantKind Kind
		}{
			{name: "unauthorized", status: http.StatusUnauthorized, wantKind: Auth},
			{name: "unprocessable", status: http.StatusUnprocessableEntity, wantKind: GitHub},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case protectionPath:
						metaTestWriteJSON(w, tt.status, planMessage)
					case rulesetPath:
						metaTestWriteJSON(w, http.StatusOK, `[]`)
					default:
						metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
					}
				}, nil)

				got, err := h.view.RequiredChecks(context.Background(), "main")
				if err == nil {
					t.Fatal("RequiredChecks() error = nil, want error")
				}
				kind, ok := KindOf(err)
				if !ok || kind != tt.wantKind {
					t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, tt.wantKind)
				}
				var apiErr *Error
				if !errors.As(err, &apiErr) || apiErr.Status != tt.status {
					t.Fatalf("error = %#v; want status %d", err, tt.status)
				}
				if !reflect.DeepEqual(got, RequiredChecks{}) {
					t.Fatalf("RequiredChecks() = %#v; want zero value", got)
				}
				reqs := h.requestsSnapshot()
				if len(reqs) != 1 || reqs[0].path != protectionPath {
					t.Fatalf("requests = %+v; want only protection request", reqs)
				}
			})
		}
	})

	t.Run("non-plan 403 stays auth", func(t *testing.T) {
		tests := []struct {
			name string
			body string
		}{
			{name: "resource not accessible", body: `{"message":"Resource not accessible by integration"}`},
			{name: "saml enforcement", body: `{"message":"Resource protected by organization SAML enforcement. You must grant your OAuth token access to this organization."}`},
			{name: "admin rights", body: `{"message":"Must have admin rights to Repository."}`},
			{name: "generic forbidden", body: `{"message":"Forbidden"}`},
			{name: "unauthorized only", body: `{"message":"unauthorized"}`},
			{name: "permission only", body: `{"message":"permission"}`},
			{name: "missing message", body: `{}`},
			{name: "empty message", body: `{"message":""}`},
			{name: "unknown message", body: `{"message":"Something went wrong"}`},
			{name: "docs url is not a plan marker", body: `{"message":"Forbidden","documentation_url":"https://docs.github.com/en/rest/upgrade-to-github-pro"}`},
			{name: "docs url in message", body: `{"message":"https://docs.github.com/en/rest/upgrade-to-github-pro"}`},
			{name: "docs url appended to plan message", body: `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature. See https://docs.github.com/en/rest/upgrade-to-github-pro"}`},
			{name: "plan message mixed with forbidden", body: `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature. Forbidden"}`},
			{name: "plan message mixed with not accessible", body: `{"message":"Resource not accessible by integration. Upgrade to GitHub Pro or make this repository public to enable this feature."}`},
			{name: "plan message mixed with saml", body: `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature. Resource protected by organization SAML enforcement."}`},
			{name: "plan message mixed with admin", body: `{"message":"Must have admin rights to Repository. Upgrade to GitHub Pro or make this repository public to enable this feature."}`},
			{name: "plan message with extra sentence", body: `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature. Contact support."}`},
			{name: "html wrapper", body: `{"message":"<p>Upgrade to GitHub Pro or make this repository public to enable this feature.</p>"}`},
			{name: "html plain body", body: `<html><body>Upgrade to GitHub Pro or make this repository public to enable this feature.</body></html>`},
			{name: "html entity", body: `{"message":"Upgrade to GitHub Pro or make this repository public to enable this feature.&lt;br&gt;"}`},
			{name: "upgrade phrase prefix near miss", body: `{"message":"Upgrade to GitHub Professional or make this repository publicly visible to enable this feature."}`},
			{name: "upgrade phrase suffix near miss", body: `{"message":"Upgrade to GitHub Project is not available"}`},
			{name: "public phrase without enable semantics", body: `{"message":"Unable to make this repository public"}`},
			{name: "public phrase only", body: `{"message":"Make this repository public"}`},
			{name: "pro requirement without upgrade phrase", body: `{"message":"This endpoint requires GitHub Pro"}`},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case protectionPath:
						metaTestWriteJSON(w, http.StatusForbidden, tt.body)
					case rulesetPath:
						metaTestWriteJSON(w, http.StatusOK, `[]`)
					default:
						metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
					}
				}, nil)

				got, err := h.view.RequiredChecks(context.Background(), "main")
				if err == nil {
					t.Fatal("RequiredChecks() error = nil, want auth error")
				}
				kind, ok := KindOf(err)
				if !ok || kind != Auth {
					t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, Auth)
				}
				var apiErr *Error
				if !errors.As(err, &apiErr) || apiErr.Status != http.StatusForbidden {
					t.Fatalf("error = %#v; want status 403", err)
				}
				if !reflect.DeepEqual(got, RequiredChecks{}) {
					t.Fatalf("RequiredChecks() = %#v; want zero value", got)
				}
				reqs := h.requestsSnapshot()
				if len(reqs) != 1 || reqs[0].path != protectionPath {
					t.Fatalf("requests = %+v; want only protection request", reqs)
				}
			})
		}
	})
}

// TestPlanLimitForbiddenClassification checks plan-limit eligibility requires status 403, auth kind, and an exact message shape.
func TestPlanLimitForbiddenClassification(t *testing.T) {
	const planMessage = "Upgrade to GitHub Pro or make this repository public to enable this feature."
	const publicMessage = "Make this repository public to enable this feature."
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "exact upgrade message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: planMessage}, want: true},
		{name: "exact public message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: publicMessage}, want: true},
		{name: "case insensitive", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "MAKE THIS REPOSITORY PUBLIC TO ENABLE THIS FEATURE"}, want: true},
		{name: "without trailing period", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "Upgrade to GitHub Pro or make this repository public to enable this feature"}, want: true},
		{name: "normalized whitespace upgrade message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "  Upgrade to GitHub Pro or\n\tmake this repository public to enable this feature.  "}, want: true},
		{name: "normalized whitespace public message without period", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "   Make this repository\n\tpublic to enable this feature   "}, want: true},
		{name: "unauthorized-only message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "unauthorized"}, want: false},
		{name: "permission-only message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "permission"}, want: false},
		{name: "unauthorized status", err: &Error{Kind: Auth, Status: http.StatusUnauthorized, Message: planMessage}, want: false},
		{name: "unprocessable status", err: &Error{Kind: Auth, Status: http.StatusUnprocessableEntity, Message: planMessage}, want: false},
		{name: "rate limited kind", err: &Error{Kind: RateLimited, Status: http.StatusForbidden, Message: planMessage}, want: false},
		{name: "branch protected kind", err: &Error{Kind: BranchProtected, Status: http.StatusForbidden, Message: planMessage}, want: false},
		{name: "missing message", err: &Error{Kind: Auth, Status: http.StatusForbidden}, want: false},
		{name: "unknown message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "Something went wrong"}, want: false},
		{name: "mixed forbidden message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: planMessage + " Forbidden"}, want: false},
		{name: "mixed not accessible message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "Resource not accessible by integration. " + planMessage}, want: false},
		{name: "docs url message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "https://docs.github.com/en/rest/upgrade-to-github-pro"}, want: false},
		{name: "html message", err: &Error{Kind: Auth, Status: http.StatusForbidden, Message: "<p>" + planMessage + "</p>"}, want: false},
		{name: "non github error", err: errors.New(planMessage), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isPlanLimitedForbidden(tt.err); got != tt.want {
				t.Fatalf("isPlanLimitedForbidden(%v) = %v; want %v", tt.err, got, tt.want)
			}
		})
	}
}

// TestRequiredChecksCaching304 checks conditional requests and 304 cache reuse for protection and ruleset reads.
func TestRequiredChecksCaching304(t *testing.T) {
	const protectionETag = `"protection-v1"`
	const rulesetETag = `"ruleset-v1"`
	protectionPath := metaTestProtectionPath("main")
	rulesetPath := metaTestRulesetPath("main")
	h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case protectionPath:
			if r.Header.Get("If-None-Match") == protectionETag {
				w.Header().Set("ETag", protectionETag)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", protectionETag)
			metaTestWriteJSON(w, http.StatusOK, `{"required_status_checks":{"checks":[{"context":"unit","app_id":7}]}}`)
		case rulesetPath:
			if r.Header.Get("If-None-Match") == rulesetETag {
				w.Header().Set("ETag", rulesetETag)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", rulesetETag)
			metaTestWriteJSON(w, http.StatusOK, `[{"type":"required_status_checks","parameters":{"required_status_checks":[{"context":"lint","integration_id":0}]}}]`)
		default:
			metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}
	}, nil)

	want := RequiredChecks{
		Checks:  []RequiredCheck{{Context: "unit", AppID: 7}, {Context: "lint"}},
		Sources: []string{"branch_protection", "ruleset"},
	}
	for call := 1; call <= 2; call++ {
		got, err := h.view.RequiredChecks(context.Background(), "main")
		if err != nil {
			t.Fatalf("RequiredChecks() call %d error = %v, want nil", call, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("RequiredChecks() call %d = %#v; want %#v", call, got, want)
		}
	}

	reqs := h.requestsSnapshot()
	if len(reqs) != 4 {
		t.Fatalf("requests = %d, want 4", len(reqs))
	}
	wantPaths := []string{protectionPath, rulesetPath, protectionPath, rulesetPath}
	for i, req := range reqs {
		if req.path != wantPaths[i] {
			t.Fatalf("request[%d].path = %q; want %q", i, req.path, wantPaths[i])
		}
	}
	if reqs[0].ifNoneMatch != "" || reqs[1].ifNoneMatch != "" {
		t.Fatalf("first call conditional headers = %q, %q; want empty", reqs[0].ifNoneMatch, reqs[1].ifNoneMatch)
	}
	if reqs[2].ifNoneMatch != protectionETag {
		t.Fatalf("second protection If-None-Match = %q; want %q", reqs[2].ifNoneMatch, protectionETag)
	}
	if reqs[3].ifNoneMatch != rulesetETag {
		t.Fatalf("second ruleset If-None-Match = %q; want %q", reqs[3].ifNoneMatch, rulesetETag)
	}
}

const (
	metaRunnersPath  = "/repos/owner/repo/actions/runners"
	metaRunnersPage1 = `{"total_count":7,"runners":[
		{"id":1,"name":"linux-1","status":"online","busy":false,"labels":[{"name":"linux"},{"name":"x64"},{"name":"gpu"}]},
		{"id":2,"name":"offline-1","status":"offline","busy":true,"labels":[{"name":"linux"}]},
		{"id":3,"name":"linux-busy","status":"online","busy":true,"labels":[{"name":"linux"}]},
		{"id":4,"name":"mac-1","status":"online","busy":false,"labels":[{"name":"macos"},{"name":"x64"}]}
	]}`
	metaRunnersPage2 = `{"total_count":7,"runners":[
		{"id":5,"name":"gpu-busy","status":"online","busy":true,"labels":[{"name":"gpu"},{"name":"linux"}]},
		{"id":6,"name":"offline-x","status":"offline","busy":false,"labels":[{"name":"gpu"}]},
		{"id":7,"name":"desktop","status":"online","busy":false,"labels":[]}
	]}`
)

func metaRunnersHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != metaRunnersPath {
		metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		return
	}
	switch r.URL.Query().Get("page") {
	case "", "1":
		w.Header().Set("Link", `<`+metaRunnersPath+`?per_page=100&page=2>; rel="next"`)
		metaTestWriteJSON(w, http.StatusOK, metaRunnersPage1)
	case "2":
		metaTestWriteJSON(w, http.StatusOK, metaRunnersPage2)
	default:
		metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
	}
}

// TestRunnersPaginationAndFiltering checks runner pagination, label filtering, online-only counts, and busy totals.
func TestRunnersPaginationAndFiltering(t *testing.T) {
	tests := []struct {
		name   string
		labels []string
		want   RunnerStatus
	}{
		{
			name:   "empty labels summarize all online runner labels",
			labels: nil,
			want: RunnerStatus{
				Total: 5,
				ByLabel: map[string]LabelCount{
					"linux": {Online: 3, Busy: 2},
					"x64":   {Online: 2, Busy: 0},
					"gpu":   {Online: 2, Busy: 1},
					"macos": {Online: 1, Busy: 0},
				},
			},
		},
		{
			name:   "empty slice behaves like no labels",
			labels: []string{},
			want: RunnerStatus{
				Total: 5,
				ByLabel: map[string]LabelCount{
					"linux": {Online: 3, Busy: 2},
					"x64":   {Online: 2, Busy: 0},
					"gpu":   {Online: 2, Busy: 1},
					"macos": {Online: 1, Busy: 0},
				},
			},
		},
		{
			name:   "requested labels filter and count each matching label",
			labels: []string{"linux", "gpu", "missing"},
			want: RunnerStatus{
				Total: 3,
				ByLabel: map[string]LabelCount{
					"linux": {Online: 3, Busy: 2},
					"gpu":   {Online: 2, Busy: 1},
				},
			},
		},
		{
			name:   "multi-label runner matches several requested labels",
			labels: []string{"macos", "x64", "missing"},
			want: RunnerStatus{
				Total: 2,
				ByLabel: map[string]LabelCount{
					"macos": {Online: 1, Busy: 0},
					"x64":   {Online: 2, Busy: 0},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newMetaTestHarness(t, metaRunnersHandler, nil)
			got, err := h.view.Runners(context.Background(), tt.labels)
			if err != nil {
				t.Fatalf("Runners() error = %v, want nil", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("Runners() = %#v; want %#v", got, tt.want)
			}
			reqs := h.requestsSnapshot()
			if len(reqs) != 2 {
				t.Fatalf("requests = %d, want 2 pages", len(reqs))
			}
			if reqs[0].method != http.MethodGet || reqs[0].path != metaRunnersPath || reqs[0].query != "per_page=100" {
				t.Fatalf("request[0] = %+v; want GET %s with per_page=100", reqs[0], metaRunnersPath)
			}
			if reqs[1].method != http.MethodGet || reqs[1].path != metaRunnersPath || reqs[1].query != "page=2&per_page=100" {
				t.Fatalf("request[1] = %+v; want GET %s page 2", reqs[1], metaRunnersPath)
			}
		})
	}
}

// TestRunnersErrors checks runner permission, not-found, and decode error classification.
func TestRunnersErrors(t *testing.T) {
	t.Run("not found", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}, nil)
		got, err := h.view.Runners(context.Background(), []string{"linux"})
		assertMetaResult(t, got, err, NotFound, http.StatusNotFound)
		if reqs := h.requestsSnapshot(); len(reqs) != 1 {
			t.Fatalf("requests = %d, want 1", len(reqs))
		}
	})

	t.Run("forbidden permission error is auth", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			metaTestWriteJSON(w, http.StatusForbidden, `{"message":"Resource not accessible by integration"}`)
		}, nil)
		status, err := h.view.Runners(context.Background(), nil)
		assertMetaResult(t, status, err, Auth, http.StatusForbidden)
		if reqs := h.requestsSnapshot(); len(reqs) != 1 {
			t.Fatalf("requests = %d, want 1", len(reqs))
		}
	})

	t.Run("later page failure returns no partial summary", func(t *testing.T) {
		h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != metaRunnersPath {
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
				return
			}
			switch r.URL.Query().Get("page") {
			case "":
				w.Header().Set("Link", `<`+metaRunnersPath+`?per_page=100&page=2>; rel="next"`)
				metaTestWriteJSON(w, http.StatusOK, `{"runners":[{"id":1,"name":"r1","status":"online","busy":false,"labels":[{"name":"linux"}]}]}`)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		}, nil)
		status, err := h.view.Runners(context.Background(), nil)
		assertMetaResult(t, status, err, NotFound, http.StatusNotFound)
		if reqs := h.requestsSnapshot(); len(reqs) != 2 {
			t.Fatalf("requests = %d, want 2", len(reqs))
		}
	})
}

func assertMetaResult(t *testing.T, got RunnerStatus, err error, wantKind Kind, wantStatus int) {
	t.Helper()
	if err == nil {
		t.Fatal("Runners() error = nil, want error")
	}
	kind, ok := KindOf(err)
	if !ok || kind != wantKind {
		t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, wantKind)
	}
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Status != wantStatus {
		t.Fatalf("error = %#v; want status %d", err, wantStatus)
	}
	if !reflect.DeepEqual(got, RunnerStatus{}) {
		t.Fatalf("Runners() = %#v; want zero value", got)
	}
}

// TestRunnersDiscoveryDoesNotConsumeTickBudget checks Runners does not consume the per-tick budget.
func TestRunnersDiscoveryDoesNotConsumeTickBudget(t *testing.T) {
	protectionPath := metaTestProtectionPath("main")
	rulesetPath := metaTestRulesetPath("main")
	h := newMetaTestHarness(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case metaRunnersPath:
			switch r.URL.Query().Get("page") {
			case "":
				w.Header().Set("Link", `<`+metaRunnersPath+`?per_page=100&page=2>; rel="next"`)
				metaTestWriteJSON(w, http.StatusOK, `{"runners":[{"id":1,"name":"r1","status":"online","busy":false,"labels":[{"name":"linux"}]}]}`)
			case "2":
				w.Header().Set("Link", `<`+metaRunnersPath+`?per_page=100&page=3>; rel="next"`)
				metaTestWriteJSON(w, http.StatusOK, `{"runners":[{"id":2,"name":"r2","status":"online","busy":false,"labels":[{"name":"linux"}]}]}`)
			case "3":
				metaTestWriteJSON(w, http.StatusOK, `{"runners":[{"id":3,"name":"r3","status":"online","busy":false,"labels":[{"name":"linux"}]}]}`)
			default:
				metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
			}
		case protectionPath:
			metaTestWriteJSON(w, http.StatusOK, `{"required_status_checks":{"checks":[{"context":"unit","app_id":0}]}}`)
		case rulesetPath:
			metaTestWriteJSON(w, http.StatusOK, `[]`)
		default:
			metaTestWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		}
	}, func(cfg *Config) {
		cfg.Budget = Budget{perTick: 2, limit: 20, reserve: 1}
	})

	status, err := h.view.Runners(context.Background(), nil)
	if err != nil {
		t.Fatalf("Runners() error = %v, want nil", err)
	}
	if status.Total != 3 {
		t.Fatalf("Runners().Total = %d; want 3", status.Total)
	}
	if reqs := h.requestsSnapshot(); len(reqs) != 3 {
		t.Fatalf("requests after Runners = %d, want 3", len(reqs))
	}

	checks, err := h.view.RequiredChecks(context.Background(), "main")
	if err != nil {
		t.Fatalf("RequiredChecks() after discovery error = %v, want nil", err)
	}
	if !reflect.DeepEqual(checks, RequiredChecks{
		Checks:  []RequiredCheck{{Context: "unit"}},
		Sources: []string{"branch_protection"},
	}) {
		t.Fatalf("RequiredChecks() = %#v; want unit from branch_protection", checks)
	}
	if reqs := h.requestsSnapshot(); len(reqs) != 5 {
		t.Fatalf("requests after first RequiredChecks = %d, want 5", len(reqs))
	}

	_, err = h.view.RequiredChecks(context.Background(), "main")
	if err == nil {
		t.Fatal("second RequiredChecks() error = nil, want rate-limited")
	}
	kind, ok := KindOf(err)
	if !ok || kind != RateLimited {
		t.Fatalf("KindOf(err) = %q, %v; want %q, true", kind, ok, RateLimited)
	}
	if reqs := h.requestsSnapshot(); len(reqs) != 5 {
		t.Fatalf("requests after budget-exhausted call = %d, want still 5", len(reqs))
	}
}
