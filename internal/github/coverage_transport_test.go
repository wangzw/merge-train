package github

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	testclock "github.com/wangzw/merge-train/internal/testkit/clock"
	fakegithub "github.com/wangzw/merge-train/internal/testkit/github"
	testrepo "github.com/wangzw/merge-train/internal/testkit/repo"
)

const covDefaultToken = "cov-default-token"

type covClock struct {
	clock  *testclock.Clock
	mu     sync.Mutex
	waits  []time.Duration
	notify chan time.Duration
}

func newCovClock(start time.Time) *covClock {
	return &covClock{
		clock:  testclock.NewClock(start),
		notify: make(chan time.Duration, 128),
	}
}

func (c *covClock) Now() time.Time {
	return c.clock.Now()
}

func (c *covClock) After(d time.Duration) <-chan time.Time {
	ch := c.clock.After(d)
	c.mu.Lock()
	c.waits = append(c.waits, d)
	c.mu.Unlock()
	select {
	case c.notify <- d:
	default:
	}
	return ch
}

func (c *covClock) Advance(d time.Duration) {
	c.clock.Advance(d)
}

func (c *covClock) nextWait(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-c.notify:
		return d
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for clock wait registration")
		return 0
	}
}

func (c *covClock) waitsRecorded() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.waits...)
}

type covGateState struct {
	remaining      int64
	limit          int64
	reserve        int64
	tokens         float64
	resetAt        time.Time
	resetPending   bool
	resource       string
	secondaryUntil time.Time
	backoffAttempt int
	backoff        time.Duration
	backoffUntil   time.Time
	probeInFlight  bool
}

func covGateSnapshot(fac *factory) covGateState {
	fac.gate.mu.Lock()
	defer fac.gate.mu.Unlock()
	return covGateState{
		remaining:      fac.gate.remaining,
		limit:          fac.gate.limit,
		reserve:        fac.gate.reserve,
		tokens:         fac.gate.tokens,
		resetAt:        fac.gate.resetAt,
		resetPending:   fac.gate.resetPending,
		resource:       fac.gate.resource,
		secondaryUntil: fac.gate.secondaryUntil,
		backoffAttempt: fac.gate.backoffAttempt,
		backoff:        fac.gate.backoff,
		backoffUntil:   fac.gate.backoffUntil,
		probeInFlight:  fac.gate.probeInFlight,
	}
}

func covGateWaiters(fac *factory) int {
	fac.gate.mu.Lock()
	defer fac.gate.mu.Unlock()
	return len(fac.gate.waiters)
}

func covFixJitter(fac *factory) {
	fac.gate.mu.Lock()
	fac.gate.jitter = func(limit time.Duration) time.Duration { return limit }
	fac.gate.mu.Unlock()
}

func covNewFake(t *testing.T, clock *covClock, remote fakegithub.Remote, mutate func(*fakegithub.Config)) *fakegithub.FakeGitHub {
	t.Helper()
	cfg := fakegithub.Config{
		Owner:  "acme",
		Repo:   "project",
		Clock:  clock,
		Remote: remote,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	fake := fakegithub.New(cfg)
	t.Cleanup(fake.Close)
	return fake
}

func covNewClient(t *testing.T, fake *fakegithub.FakeGitHub, clock *covClock, mutate func(*Config)) (Client, *factory) {
	t.Helper()
	cfg := Config{
		Owner:   "acme",
		Repo:    "project",
		BaseURL: fake.URL(),
		Token:   covDefaultToken,
		Now:     clock.Now,
		After:   clock.After,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	f, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	fac := f.(*factory)
	return fac.View("main"), fac
}

func covLinearRepo(t *testing.T) (*testrepo.Repo, string, string) {
	t.Helper()
	r := testrepo.NewRepo(t)
	base := r.Commit("main", map[string]string{"README.md": "base\n"})
	r.Push("main")
	next := r.Commit("feature", map[string]string{"next.txt": "next\n"})
	r.Push("feature")
	return r, base, next
}

func covDivergentRepo(t *testing.T) (*testrepo.Repo, string, string) {
	t.Helper()
	r := testrepo.NewRepo(t)
	r.Commit("main", map[string]string{"README.md": "base\n"})
	r.Push("main")
	feature := r.Commit("feature", map[string]string{"feature.txt": "feature\n"})
	r.Push("feature")
	mainHead := r.Commit("main", map[string]string{"main.txt": "main\n"})
	r.Push("main")
	return r, mainHead, feature
}

func covCacheKeys(fac *factory) []string {
	fac.cache.mu.Lock()
	defer fac.cache.mu.Unlock()
	keys := make([]string, 0, len(fac.cache.items))
	for key := range fac.cache.items {
		keys = append(keys, key)
	}
	return keys
}

func covCacheEntry(t *testing.T, fac *factory, key string) cacheEntry {
	t.Helper()
	entry, ok := fac.cache.get(key)
	if !ok {
		t.Fatalf("cache entry %q missing", key)
	}
	return entry
}

func covTokenDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func covWaitError(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for client call")
		return nil
	}
}

func covIsKind(err error, want Kind) bool {
	kind, ok := KindOf(err)
	return ok && kind == want
}

type covTokenSource struct {
	mu    sync.Mutex
	token string
	calls int
}

func (s *covTokenSource) Token(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return s.token, nil
}

func (s *covTokenSource) set(token string) {
	s.mu.Lock()
	s.token = token
	s.mu.Unlock()
}

// TestGitHubCoverageTransportConditionalReuseAndLinkPagination checks ETag conditional requests, 304 body reuse, Link continuation across cached pages and cache replacement after a body change against the fake GitHub request log.
func TestGitHubCoverageTransportConditionalReuseAndLinkPagination(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clk := newCovClock(start)
	fake := covNewFake(t, clk, nil, nil)
	runs := make([]fakegithub.CheckRun, 150)
	for i := range runs {
		runs[i] = fakegithub.CheckRun{
			ID:         int64(i + 1),
			Name:       fmt.Sprintf("check-%03d", i+1),
			Status:     "completed",
			Conclusion: "success",
		}
	}
	fake.SetChecks("H", runs...)
	client, fac := covNewClient(t, fake, clk, nil)
	ctx := context.Background()
	const path = "/repos/acme/project/commits/H/check-runs"
	keyPage1 := cacheKey(covDefaultToken, http.MethodGet, path, url.Values{"per_page": {"100"}})
	keyPage2 := cacheKey(covDefaultToken, http.MethodGet, path, url.Values{"page": {"2"}, "per_page": {"100"}})

	checks1, err := client.CheckRuns(ctx, "H", CheckFilter{})
	if err != nil {
		t.Fatalf("first CheckRuns() error = %v, want nil", err)
	}
	if len(checks1) != 150 || checks1[0].ID != 1 || checks1[149].ID != 150 {
		t.Fatalf("first CheckRuns() len = %d, want 150 runs from 1 to 150", len(checks1))
	}
	requests := fake.Requests()
	if len(requests) != 2 {
		t.Fatalf("requests after first CheckRuns() = %d, want 2 pages", len(requests))
	}
	if requests[0].Status != http.StatusOK || requests[1].Status != http.StatusOK {
		t.Fatalf("first page statuses = %d,%d, want 200,200", requests[0].Status, requests[1].Status)
	}
	if requests[0].Query.Get("per_page") != "100" || requests[0].Query.Get("page") != "" {
		t.Fatalf("first page query = %v, want per_page=100 without page", requests[0].Query)
	}
	if requests[1].Query.Get("per_page") != "100" || requests[1].Query.Get("page") != "2" {
		t.Fatalf("second page query = %v, want per_page=100 page=2", requests[1].Query)
	}
	if requests[0].Headers.Get("If-None-Match") != "" || requests[1].Headers.Get("If-None-Match") != "" {
		t.Fatalf("first conditional headers = %q,%q, want empty", requests[0].Headers.Get("If-None-Match"), requests[1].Headers.Get("If-None-Match"))
	}
	entry1 := covCacheEntry(t, fac, keyPage1)
	entry2 := covCacheEntry(t, fac, keyPage2)
	if entry1.ETag == "" || entry2.ETag == "" || entry1.ETag == entry2.ETag {
		t.Fatalf("page etags = %q,%q, want distinct non-empty values", entry1.ETag, entry2.ETag)
	}
	if !strings.Contains(entry1.Link, `rel="next"`) {
		t.Fatalf("page 1 cached Link = %q, want rel=next", entry1.Link)
	}

	checks2, err := client.CheckRuns(ctx, "H", CheckFilter{})
	if err != nil {
		t.Fatalf("second CheckRuns() error = %v, want nil", err)
	}
	if !reflect.DeepEqual(checks2, checks1) {
		t.Fatalf("second CheckRuns() = %d runs, want cached body equal to first", len(checks2))
	}
	requests = fake.Requests()
	if len(requests) != 4 {
		t.Fatalf("requests after second CheckRuns() = %d, want 4 pages", len(requests))
	}
	if requests[2].Status != http.StatusNotModified || requests[3].Status != http.StatusNotModified {
		t.Fatalf("second page statuses = %d,%d, want 304,304", requests[2].Status, requests[3].Status)
	}
	if requests[2].Headers.Get("If-None-Match") != entry1.ETag {
		t.Fatalf("second page 1 If-None-Match = %q, want %q", requests[2].Headers.Get("If-None-Match"), entry1.ETag)
	}
	if requests[3].Headers.Get("If-None-Match") != entry2.ETag {
		t.Fatalf("second page 2 If-None-Match = %q, want %q", requests[3].Headers.Get("If-None-Match"), entry2.ETag)
	}
	if requests[3].Query.Get("page") != "2" {
		t.Fatalf("second page 2 query = %v, want page=2 from cached Link", requests[3].Query)
	}

	fake.CompleteCheck("H", 42, "failure")
	checks3, err := client.CheckRuns(ctx, "H", CheckFilter{})
	if err != nil {
		t.Fatalf("third CheckRuns() error = %v, want nil", err)
	}
	if len(checks3) != 150 || checks3[41].ID != 42 || checks3[41].Conclusion != "failure" {
		t.Fatalf("third CheckRuns() check 42 = %+v, want completed failure", checks3[41])
	}
	requests = fake.Requests()
	if len(requests) != 6 {
		t.Fatalf("requests after third CheckRuns() = %d, want 6 pages", len(requests))
	}
	if requests[4].Status != http.StatusOK || requests[4].Headers.Get("If-None-Match") != entry1.ETag {
		t.Fatalf("changed page 1 request status/conditional = %d/%q, want 200/%q", requests[4].Status, requests[4].Headers.Get("If-None-Match"), entry1.ETag)
	}
	if requests[5].Status != http.StatusNotModified || requests[5].Headers.Get("If-None-Match") != entry2.ETag || requests[5].Query.Get("page") != "2" {
		t.Fatalf("unchanged page 2 request = %d/%q/%v, want 304/%q/page=2", requests[5].Status, requests[5].Headers.Get("If-None-Match"), requests[5].Query, entry2.ETag)
	}
	updated1 := covCacheEntry(t, fac, keyPage1)
	if updated1.ETag == "" || updated1.ETag == entry1.ETag || !strings.Contains(updated1.Link, `rel="next"`) {
		t.Fatalf("updated page 1 cache = %+v, want new ETag and Link", updated1)
	}
	if again2 := covCacheEntry(t, fac, keyPage2); again2.ETag != entry2.ETag {
		t.Fatalf("unchanged page 2 ETag = %q, want %q", again2.ETag, entry2.ETag)
	}

	checks4, err := client.CheckRuns(ctx, "H", CheckFilter{})
	if err != nil {
		t.Fatalf("fourth CheckRuns() error = %v, want nil", err)
	}
	if !reflect.DeepEqual(checks4, checks3) {
		t.Fatalf("fourth CheckRuns() = %d runs, want cached body equal to third", len(checks4))
	}
	requests = fake.Requests()
	if len(requests) != 8 {
		t.Fatalf("requests after fourth CheckRuns() = %d, want 8 pages", len(requests))
	}
	if requests[6].Status != http.StatusNotModified || requests[6].Headers.Get("If-None-Match") != updated1.ETag {
		t.Fatalf("fourth page 1 request = %d/%q, want 304/%q", requests[6].Status, requests[6].Headers.Get("If-None-Match"), updated1.ETag)
	}
	if requests[7].Status != http.StatusNotModified || requests[7].Headers.Get("If-None-Match") != entry2.ETag {
		t.Fatalf("fourth page 2 request = %d/%q, want 304/%q", requests[7].Status, requests[7].Headers.Get("If-None-Match"), entry2.ETag)
	}
}

// TestGitHubCoverageTransportPaginationLimit checks fifty pages succeed while a next link on page fifty fails with github-error without requesting page fifty-one.
func TestGitHubCoverageTransportPaginationLimit(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	t.Run("fifty pages succeed", func(t *testing.T) {
		clk := newCovClock(start)
		fake := covNewFake(t, clk, nil, nil)
		runners := make([]fakegithub.Runner, 5000)
		for i := range runners {
			runners[i] = fakegithub.Runner{
				ID:     int64(i + 1),
				Name:   fmt.Sprintf("runner-%04d", i+1),
				Status: "online",
			}
		}
		fake.SetRunners(runners...)
		client, _ := covNewClient(t, fake, clk, nil)

		status, err := client.Runners(context.Background(), nil)
		if err != nil {
			t.Fatalf("Runners() error = %v, want nil at 50 pages", err)
		}
		if status.Total != 5000 {
			t.Fatalf("Runners() total = %d, want 5000", status.Total)
		}
		requests := fake.Requests()
		if len(requests) != 50 {
			t.Fatalf("requests = %d, want 50 pages", len(requests))
		}
		for i, req := range requests {
			if req.Status != http.StatusOK || req.Query.Get("per_page") != "100" {
				t.Fatalf("request %d status/per_page = %d/%q, want 200/100", i+1, req.Status, req.Query.Get("per_page"))
			}
			if i == 0 {
				if req.Query.Get("page") != "" {
					t.Fatalf("request 1 page = %q, want empty", req.Query.Get("page"))
				}
				continue
			}
			if req.Query.Get("page") != strconv.Itoa(i+1) {
				t.Fatalf("request %d page = %q, want %d", i+1, req.Query.Get("page"), i+1)
			}
		}
		if waits := clk.waitsRecorded(); len(waits) != 0 {
			t.Fatalf("clock waits = %v, want none", waits)
		}
	})

	t.Run("next link on page fifty rejected", func(t *testing.T) {
		clk := newCovClock(start)
		fake := covNewFake(t, clk, nil, nil)
		runners := make([]fakegithub.Runner, 5001)
		for i := range runners {
			runners[i] = fakegithub.Runner{
				ID:     int64(i + 1),
				Name:   fmt.Sprintf("runner-%04d", i+1),
				Status: "online",
			}
		}
		fake.SetRunners(runners...)
		client, _ := covNewClient(t, fake, clk, nil)

		status, err := client.Runners(context.Background(), nil)
		if err == nil {
			t.Fatal("Runners() error = nil, want pagination limit error")
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("Runners() error = %T %v, want *Error", err, err)
		}
		if apiErr.Kind != GitHub || apiErr.Status != 0 || !strings.Contains(apiErr.Message, "50") {
			t.Fatalf("Runners() error = %+v, want github-error mentioning 50 pages", apiErr)
		}
		if !covIsKind(err, GitHub) {
			t.Fatalf("KindOf(%v) != github-error", err)
		}
		if status.Total != 0 {
			t.Fatalf("Runners() status = %+v, want zero on error", status)
		}
		requests := fake.Requests()
		if len(requests) != 50 {
			t.Fatalf("requests = %d, want 50 pages and no page 51", len(requests))
		}
		for i, req := range requests {
			if req.Status != http.StatusOK || req.Query.Get("per_page") != "100" {
				t.Fatalf("request %d status/per_page = %d/%q, want 200/100", i+1, req.Status, req.Query.Get("per_page"))
			}
			if i == 0 {
				if req.Query.Get("page") != "" {
					t.Fatalf("request 1 page = %q, want empty", req.Query.Get("page"))
				}
				continue
			}
			if req.Query.Get("page") != strconv.Itoa(i+1) {
				t.Fatalf("request %d page = %q, want %d", i+1, req.Query.Get("page"), i+1)
			}
		}
	})
}

// TestGitHubCoverageTransportTokenRotationCacheScope checks rotating TokenSource changes the cache key scope, misses the previous entry, and keeps raw tokens out of errors and cache keys.
func TestGitHubCoverageTransportTokenRotationCacheScope(t *testing.T) {
	const (
		tokenA = "ghp_cov_old_token_alpha"
		tokenB = "ghp_cov_new_token_beta"
	)
	clk := newCovClock(time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC))
	r, mainHead, _ := covLinearRepo(t)
	fake := covNewFake(t, clk, r, nil)
	tokens := &covTokenSource{token: tokenA}
	client, fac := covNewClient(t, fake, clk, func(cfg *Config) {
		cfg.TokenSource = tokens
		cfg.Token = ""
	})
	ctx := context.Background()
	const refPath = "/repos/acme/project/git/ref/heads/main"
	keyA := cacheKey(tokenA, http.MethodGet, refPath, nil)
	keyB := cacheKey(tokenB, http.MethodGet, refPath, nil)
	if keyA == keyB || !strings.Contains(keyA, covTokenDigest(tokenA)) || !strings.Contains(keyB, covTokenDigest(tokenB)) {
		t.Fatalf("cache keys = %q,%q, want distinct keys containing token digests", keyA, keyB)
	}

	head, err := client.BranchHead(ctx, "main")
	if err != nil || head != mainHead {
		t.Fatalf("first BranchHead(main) = (%q, %v), want (%q, nil)", head, err, mainHead)
	}
	requests := fake.Requests()
	if len(requests) != 1 {
		t.Fatalf("requests after first BranchHead() = %d, want 1", len(requests))
	}
	if requests[0].Status != http.StatusOK || requests[0].Headers.Get("Authorization") != "Bearer "+tokenA || requests[0].Headers.Get("If-None-Match") != "" {
		t.Fatalf("first BranchHead request = status %d auth %q conditional %q", requests[0].Status, requests[0].Headers.Get("Authorization"), requests[0].Headers.Get("If-None-Match"))
	}
	entryA := covCacheEntry(t, fac, keyA)
	if entryA.ETag == "" {
		t.Fatal("first BranchHead did not cache an ETag")
	}
	if keys := covCacheKeys(fac); len(keys) != 1 || keys[0] != keyA {
		t.Fatalf("cache keys = %v, want only key scoped to first token", keys)
	}
	if strings.Contains(keyA, tokenA) {
		t.Fatalf("cache key %q contains raw token", keyA)
	}

	fake.Inject(fakegithub.Fault{
		Endpoint: "GET /repos/acme/project/commits/H/check-runs",
		Status:   http.StatusUnauthorized,
		Body:     `{"message":"bad credentials for ` + tokenA + `"}`,
	})
	_, checkErr := client.CheckRuns(ctx, "H", CheckFilter{})
	if checkErr == nil {
		t.Fatal("unauthorized CheckRuns() error = nil, want auth error")
	}
	var apiErr *Error
	if !errors.As(checkErr, &apiErr) || apiErr.Kind != Auth || apiErr.Status != http.StatusUnauthorized {
		t.Fatalf("unauthorized CheckRuns() error = %v, want auth 401", checkErr)
	}
	if !covIsKind(checkErr, Auth) {
		t.Fatalf("KindOf(%v) != auth", checkErr)
	}
	if strings.Contains(checkErr.Error(), tokenA) || !strings.Contains(checkErr.Error(), "[redacted]") {
		t.Fatalf("error text = %q, want token redacted", checkErr.Error())
	}
	requests = fake.Requests()
	if len(requests) != 2 || requests[1].Status != http.StatusUnauthorized || requests[1].Headers.Get("Authorization") != "Bearer "+tokenA {
		t.Fatalf("second request = %+v, want token A unauthorized", requests)
	}

	tokens.set(tokenB)
	head, err = client.BranchHead(ctx, "main")
	if err != nil || head != mainHead {
		t.Fatalf("rotated BranchHead(main) = (%q, %v), want (%q, nil)", head, err, mainHead)
	}
	requests = fake.Requests()
	if len(requests) != 3 {
		t.Fatalf("requests after rotated BranchHead() = %d, want 3", len(requests))
	}
	if requests[2].Status != http.StatusOK || requests[2].Headers.Get("Authorization") != "Bearer "+tokenB || requests[2].Headers.Get("If-None-Match") != "" {
		t.Fatalf("rotated request = status %d auth %q conditional %q, want miss with token B", requests[2].Status, requests[2].Headers.Get("Authorization"), requests[2].Headers.Get("If-None-Match"))
	}
	keys := covCacheKeys(fac)
	if len(keys) != 2 {
		t.Fatalf("cache keys after rotation = %v, want 2 scoped entries", keys)
	}
	seenA, seenB := false, false
	for _, key := range keys {
		if key == keyA {
			seenA = true
		}
		if key == keyB {
			seenB = true
		}
		if strings.Contains(key, tokenA) || strings.Contains(key, tokenB) {
			t.Fatalf("cache key %q contains a raw token", key)
		}
	}
	if !seenA || !seenB {
		t.Fatalf("cache keys = %v, want both %q and %q", keys, keyA, keyB)
	}
	entryB := covCacheEntry(t, fac, keyB)
	if entryB.ETag == "" {
		t.Fatal("rotated BranchHead did not cache an ETag")
	}

	head, err = client.BranchHead(ctx, "main")
	if err != nil || head != mainHead {
		t.Fatalf("second rotated BranchHead(main) = (%q, %v), want (%q, nil)", head, err, mainHead)
	}
	requests = fake.Requests()
	if len(requests) != 4 {
		t.Fatalf("requests after second rotated BranchHead() = %d, want 4", len(requests))
	}
	if requests[3].Status != http.StatusNotModified || requests[3].Headers.Get("Authorization") != "Bearer "+tokenB || requests[3].Headers.Get("If-None-Match") != entryB.ETag {
		t.Fatalf("second rotated request = status %d auth %q conditional %q, want 304 for token B", requests[3].Status, requests[3].Headers.Get("Authorization"), requests[3].Headers.Get("If-None-Match"))
	}
	if keys := covCacheKeys(fac); len(keys) != 2 {
		t.Fatalf("cache keys after conditional hit = %v, want 2", keys)
	}
}
