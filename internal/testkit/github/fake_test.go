package github

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// githubTestHangTimeout matches testkit.HangTimeout. Package-internal github
// tests cannot import testkit because testkit imports github.
const githubTestHangTimeout = 2 * time.Minute

func init() {
	registerRoute("GET", "/repos/{owner}/{repo}/__test_core__/single", false, coreTestSingleHandler)
	registerRoute("GET", "/repos/{owner}/{repo}/__test_core__/list", true, coreTestListHandler)
	registerRoute("GET", "/repos/{owner}/{repo}/__test_core__/array", true, coreTestArrayHandler)
	registerRoute("POST", "/repos/{owner}/{repo}/__test_core__/mutate", false, coreTestMutateHandler)
	registerRoute("GET", "/repos/{owner}/{repo}/__test_core__/redirect", false, coreTestRedirectHandler)
	registerRoute("GET", "/repos/{owner}/{repo}/__test_core__/branch/{branch}/end", false, coreTestBranchHandler)
	registerRoute("GET", "/repos/{owner}/{repo}/__test_core__/one/{name}", false, coreTestOneHandler)
	registerRoute("POST", "/repos/{owner}/{repo}/__test_core__/reject", false, coreTestRejectHandler)
}

func coreTestSingleHandler(f *FakeGitHub, _ *routeRequest) routeResponse {
	runners := f.store.runnersSnapshot()
	names := make([]string, len(runners))
	for i, runner := range runners {
		names[i] = runner.Name
	}
	return jsonResponse(http.StatusOK, map[string]any{
		"count": len(runners),
		"names": names,
	})
}

func coreTestListHandler(f *FakeGitHub, _ *routeRequest) routeResponse {
	runners := f.store.runnersSnapshot()
	return listResponse(runners, func(page []Runner, total int) any {
		return map[string]any{
			"total_count": total,
			"runners":     page,
		}
	})
}

func coreTestArrayHandler(f *FakeGitHub, _ *routeRequest) routeResponse {
	runners := f.store.runnersSnapshot()
	return listResponse(runners, func(page []Runner, _ int) any {
		return page
	})
}

func coreTestMutateHandler(f *FakeGitHub, _ *routeRequest) routeResponse {
	f.SetPushRestriction("__test_marker__", "mutated")
	return jsonResponse(http.StatusOK, map[string]any{"mutated": true})
}

func coreTestRedirectHandler(f *FakeGitHub, _ *routeRequest) routeResponse {
	return redirectResponse("/repos/" + f.owner + "/" + f.repo + "/__test_core__/single")
}

func coreTestBranchHandler(_ *FakeGitHub, req *routeRequest) routeResponse {
	return jsonResponse(http.StatusOK, map[string]any{
		"branch": req.Params["branch"],
		"owner":  req.Params["owner"],
		"repo":   req.Params["repo"],
	})
}

func coreTestOneHandler(_ *FakeGitHub, req *routeRequest) routeResponse {
	return jsonResponse(http.StatusOK, map[string]any{"name": req.Params["name"]})
}

func coreTestRejectHandler(_ *FakeGitHub, _ *routeRequest) routeResponse {
	return errorResponse(http.StatusUnprocessableEntity, "rejected")
}

type coreTestBrokenRemote struct {
	err error
}

func (r *coreTestBrokenRemote) RemoteHead(string) (string, bool) { return "", false }

func (r *coreTestBrokenRemote) UpdateRemoteRef(string, string) error { return r.err }

func (r *coreTestBrokenRemote) DeleteRemoteRef(string) error { return r.err }

func (r *coreTestBrokenRemote) LastRemoteError() error { return r.err }

func newCoreTestFake(t *testing.T, configure func(*Config)) *FakeGitHub {
	t.Helper()
	cfg := Config{Owner: "acme", Repo: "project"}
	if configure != nil {
		configure(&cfg)
	}
	f := New(cfg)
	t.Cleanup(f.Close)
	return f
}

func newCoreHTTPClient() *http.Client {
	return &http.Client{
		Timeout: githubTestHangTimeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func coreDoRequest(t *testing.T, f *FakeGitHub, method, path string, body []byte, headers http.Header) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, f.URL()+path, reader)
	if err != nil {
		t.Fatalf("construct request: %v", err)
	}
	for key, values := range headers {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}
	resp, err := newCoreHTTPClient().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	responseBody, err := io.ReadAll(resp.Body)
	if err != nil {
		resp.Body.Close()
		t.Fatalf("read response: %v", err)
	}
	resp.Body.Close()
	return resp, responseBody
}

func coreDecodeBody(t *testing.T, body []byte, target any) {
	t.Helper()
	if err := json.Unmarshal(body, target); err != nil {
		t.Fatalf("decode body %q: %v", string(body), err)
	}
}

func coreWaitForRecordedRequests(t *testing.T, f *FakeGitHub, count int) {
	t.Helper()
	deadline := time.Now().Add(githubTestHangTimeout)
	for {
		if len(f.Requests()) >= count {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d requests, got %d", count, len(f.Requests()))
		}
		time.Sleep(time.Millisecond)
	}
}

type coreManualClock struct {
	mu  sync.Mutex
	now time.Time
}

func newCoreManualClock(start time.Time) *coreManualClock {
	return &coreManualClock{now: start}
}

func (c *coreManualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *coreManualClock) Set(now time.Time) {
	c.mu.Lock()
	c.now = now
	c.mu.Unlock()
}

// TestServerListensOnLoopbackEphemeralPortAndCloseIsIdempotent checks that the server binds a loopback ephemeral port and repeated Close calls are safe.
func TestServerListensOnLoopbackEphemeralPortAndCloseIsIdempotent(t *testing.T) {
	f := newCoreTestFake(t, nil)
	parsed, err := url.Parse(f.URL())
	if err != nil {
		t.Fatalf("parse URL: %v", err)
	}
	host, port, err := net.SplitHostPort(parsed.Host)
	if err != nil {
		t.Fatalf("split host: %v", err)
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		t.Fatalf("server host %q is not loopback", host)
	}
	if port == "" || port == "0" {
		t.Fatalf("server port %q is not an ephemeral port", port)
	}
	resp, _ := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	f.Close()
	f.Close()
	f.Close()
}

// TestRequestsAreRecordedInOrderWithDeepCopies checks request ordering, metadata and that returned request snapshots isolate recorded data.
func TestRequestsAreRecordedInOrderWithDeepCopies(t *testing.T) {
	f := newCoreTestFake(t, nil)
	headers := http.Header{"X-Test": []string{"one"}}
	resp, _ := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single?alpha=1&alpha=2&beta=x", nil, headers)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("single status = %d", resp.StatusCode)
	}
	body := []byte(`{"payload":"data"}`)
	resp, _ = coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/mutate?q=v", body, http.Header{
		"Content-Type": []string{"application/json"},
		"X-Test":       []string{"two"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mutate status = %d", resp.StatusCode)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/branch/train%2Fmain/end", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("branch status = %d", resp.StatusCode)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/not/modelled", nil, nil)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("unmodelled status = %d, want 501", resp.StatusCode)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/other/project/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("wrong owner status = %d, want 501", resp.StatusCode)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/other/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("wrong repo status = %d, want 501", resp.StatusCode)
	}

	requests := f.Requests()
	if len(requests) != 6 {
		t.Fatalf("recorded %d requests, want 6", len(requests))
	}
	for i, request := range requests {
		if request.Seq != i+1 {
			t.Fatalf("request %d seq = %d, want %d", i, request.Seq, i+1)
		}
		if request.At.IsZero() {
			t.Fatalf("request %d has zero timestamp", i)
		}
	}
	first := requests[0]
	if first.Method != http.MethodGet || first.Path != "/repos/acme/project/__test_core__/single" {
		t.Fatalf("first request method/path = %s %s", first.Method, first.Path)
	}
	if got := first.Query["alpha"]; len(got) != 2 || got[0] != "1" || got[1] != "2" {
		t.Fatalf("first request alpha query = %v", got)
	}
	if got := first.Query.Get("beta"); got != "x" {
		t.Fatalf("first request beta query = %q", got)
	}
	if got := first.Headers.Get("X-Test"); got != "one" {
		t.Fatalf("first request header = %q", got)
	}
	if len(first.Body) != 0 {
		t.Fatalf("first request body = %q, want empty", first.Body)
	}
	if first.Route != "/repos/acme/project/__test_core__/single" || !first.Modelled || first.Status != http.StatusOK {
		t.Fatalf("first request metadata = %+v", first)
	}

	second := requests[1]
	if second.Method != http.MethodPost || second.Status != http.StatusOK {
		t.Fatalf("second request = %+v", second)
	}
	if !bytes.Equal(second.Body, body) {
		t.Fatalf("second request body = %q, want %q", second.Body, body)
	}
	if second.Query.Get("q") != "v" || second.Headers.Get("X-Test") != "two" {
		t.Fatalf("second request query/header = %q %q", second.Query.Get("q"), second.Headers.Get("X-Test"))
	}
	if second.Route != "/repos/acme/project/__test_core__/mutate" {
		t.Fatalf("second route = %q", second.Route)
	}

	third := requests[2]
	if third.Path != "/repos/acme/project/__test_core__/branch/train/main/end" {
		t.Fatalf("third decoded path = %q", third.Path)
	}
	if third.Route != "/repos/acme/project/__test_core__/branch/{branch}/end" {
		t.Fatalf("third route = %q", third.Route)
	}

	for i := 3; i < 6; i++ {
		if requests[i].Modelled || requests[i].Route != "" || requests[i].Status != http.StatusNotImplemented {
			t.Fatalf("unmodelled request %d = %+v", i, requests[i])
		}
	}
	unmodelled := f.Unmodelled()
	if len(unmodelled) != 3 {
		t.Fatalf("unmodelled count = %d, want 3", len(unmodelled))
	}
	if unmodelled[0].Seq != 4 || unmodelled[1].Seq != 5 || unmodelled[2].Seq != 6 {
		t.Fatalf("unmodelled seqs = %d,%d,%d", unmodelled[0].Seq, unmodelled[1].Seq, unmodelled[2].Seq)
	}

	snapshot := f.Requests()
	snapshot[0].Query["alpha"][0] = "changed"
	snapshot[0].Headers.Set("X-Test", "changed")
	snapshot[0].Route = "changed"
	snapshot[1].Body[0] = 'X'
	snapshotUnmodelled := f.Unmodelled()
	snapshotUnmodelled[0].Path = "changed"
	fresh := f.Requests()
	if fresh[0].Query["alpha"][0] != "1" {
		t.Fatalf("query mutation leaked: %v", fresh[0].Query)
	}
	if fresh[0].Headers.Get("X-Test") != "one" {
		t.Fatalf("header mutation leaked: %v", fresh[0].Headers)
	}
	if fresh[0].Route != "/repos/acme/project/__test_core__/single" {
		t.Fatalf("route mutation leaked: %q", fresh[0].Route)
	}
	if !bytes.Equal(fresh[1].Body, body) {
		t.Fatalf("body mutation leaked: %q", fresh[1].Body)
	}
	if freshUnmodelled := f.Unmodelled(); freshUnmodelled[0].Path != "/not/modelled" {
		t.Fatalf("unmodelled copy mutation leaked: %q", freshUnmodelled[0].Path)
	}
}

// TestRoutePlaceholderMatching checks single-segment, multi-segment and method matching for registered routes.
func TestRoutePlaceholderMatching(t *testing.T) {
	f := newCoreTestFake(t, nil)
	resp, body := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/branch/train/main/end", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("multi-segment branch status = %d", resp.StatusCode)
	}
	var branch map[string]string
	coreDecodeBody(t, body, &branch)
	if branch["branch"] != "train/main" || branch["owner"] != "acme" || branch["repo"] != "project" {
		t.Fatalf("branch params = %v", branch)
	}
	resp, body = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/one/single", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("single-segment placeholder status = %d", resp.StatusCode)
	}
	var one map[string]string
	coreDecodeBody(t, body, &one)
	if one["name"] != "single" {
		t.Fatalf("single placeholder param = %v", one)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/one/a/b", nil, nil)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("single placeholder with slash status = %d, want 501", resp.StatusCode)
	}
	if len(f.Unmodelled()) != 1 {
		t.Fatalf("unmodelled count = %d, want 1", len(f.Unmodelled()))
	}
	resp, _ = coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("wrong method status = %d, want 501", resp.StatusCode)
	}
}

// TestFaultMatchingConsumptionAndUnconsumed checks fault matching, per-use consumption and unconsumed fault reporting.
func TestFaultMatchingConsumptionAndUnconsumed(t *testing.T) {
	f := newCoreTestFake(t, nil)
	f.Inject(Fault{
		Endpoint: "get /repos/{owner}/{repo}/__test_core__/single",
		Status:   http.StatusTooManyRequests,
		Body:     `{"message":"slow down"}`,
		Headers:  map[string]string{"Retry-After": "7", "X-RateLimit-Remaining": "0"},
		Times:    2,
	})
	f.Inject(Fault{
		Endpoint: "POST /repos/acme/project/__test_core__/mutate",
		Status:   http.StatusBadGateway,
		Times:    1,
	})

	resp, body := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("first fault status = %d, want 429", resp.StatusCode)
	}
	if string(body) != `{"message":"slow down"}` {
		t.Fatalf("first fault body = %q", body)
	}
	if resp.Header.Get("Retry-After") != "7" || resp.Header.Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("fault headers = %v", resp.Header)
	}
	resp, _ = coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/mutate", nil, nil)
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("second fault status = %d, want 502", resp.StatusCode)
	}
	if got := f.store.pushRestrictionFor("__test_marker__"); got != "" {
		t.Fatalf("non-ApplyThenFail fault executed side effect: %q", got)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second single fault status = %d, want 429", resp.StatusCode)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("third single status = %d, want 200", resp.StatusCode)
	}
	if left := f.UnconsumedFaults(); len(left) != 0 {
		t.Fatalf("unconsumed faults = %+v, want none", left)
	}
	requests := f.Requests()
	if requests[0].Status != http.StatusTooManyRequests || requests[3].Status != http.StatusOK {
		t.Fatalf("recorded fault statuses = %d, %d", requests[0].Status, requests[3].Status)
	}
}

// TestFaultQueueOrderDefaultTimesAndUnmodelledExclusion checks fault ordering, default use counts and that unmodelled requests consume no faults.
func TestFaultQueueOrderDefaultTimesAndUnmodelledExclusion(t *testing.T) {
	f := newCoreTestFake(t, nil)
	f.Inject(Fault{Status: http.StatusInternalServerError, Times: 1})
	f.Inject(Fault{Status: http.StatusServiceUnavailable})
	resp, _ := coreDoRequest(t, f, http.MethodGet, "/unmodelled", nil, nil)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("unmodelled status = %d, want 501", resp.StatusCode)
	}
	if left := f.UnconsumedFaults(); len(left) != 2 {
		t.Fatalf("unmodelled request consumed faults: %+v", left)
	}
	for index, want := range []int{http.StatusInternalServerError, http.StatusServiceUnavailable, http.StatusOK} {
		resp, _ := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
		if resp.StatusCode != want {
			t.Fatalf("request %d status = %d, want %d", index, resp.StatusCode, want)
		}
	}

	headers := map[string]string{"Retry-After": "3"}
	f2 := newCoreTestFake(t, nil)
	f2.Inject(Fault{
		Endpoint: "GET /repos/acme/project/__test_core__/single",
		Status:   http.StatusForbidden,
		Headers:  headers,
		Times:    2,
	})
	resp, _ = coreDoRequest(t, f2, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("partial fault status = %d", resp.StatusCode)
	}
	headers["Retry-After"] = "99"
	left := f2.UnconsumedFaults()
	if len(left) != 1 {
		t.Fatalf("unconsumed count = %d, want 1", len(left))
	}
	if left[0].Times != 1 || left[0].Endpoint != "GET /repos/acme/project/__test_core__/single" {
		t.Fatalf("unconsumed fault = %+v", left[0])
	}
	if left[0].Headers["Retry-After"] != "3" {
		t.Fatalf("fault header copy = %v", left[0].Headers)
	}
	left[0].Headers["Retry-After"] = "77"
	left[0].Endpoint = "changed"
	fresh := f2.UnconsumedFaults()
	if fresh[0].Headers["Retry-After"] != "3" || fresh[0].Endpoint != "GET /repos/acme/project/__test_core__/single" {
		t.Fatalf("unconsumed fault mutation leaked: %+v", fresh[0])
	}

	f3 := newCoreTestFake(t, nil)
	f3.Inject(Fault{Endpoint: "GET /repos/acme/project/__test_core__/single", Status: http.StatusServiceUnavailable, Times: 0})
	resp, _ = coreDoRequest(t, f3, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("zero Times fault status = %d, want 503", resp.StatusCode)
	}
	resp, _ = coreDoRequest(t, f3, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("zero Times fault second status = %d, want 200", resp.StatusCode)
	}
}

// TestFaultDelayAndCancellationSkipSideEffects checks delay handling, default status and cancellation before side effects.
func TestFaultDelayAndCancellationSkipSideEffects(t *testing.T) {
	f := newCoreTestFake(t, nil)
	f.Inject(Fault{
		Endpoint: "POST /repos/{owner}/{repo}/__test_core__/mutate",
		Status:   http.StatusServiceUnavailable,
		Delay:    40 * time.Millisecond,
		Times:    1,
	})
	start := time.Now()
	resp, _ := coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/mutate", nil, nil)
	elapsed := time.Since(start)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("delayed fault status = %d, want 503", resp.StatusCode)
	}
	if elapsed < 40*time.Millisecond {
		t.Fatalf("delayed fault returned after %v, want at least 40ms", elapsed)
	}
	if got := f.store.pushRestrictionFor("__test_marker__"); got != "" {
		t.Fatalf("delayed non-apply fault ran handler: %q", got)
	}

	f2 := newCoreTestFake(t, nil)
	f2.Inject(Fault{
		Endpoint: "POST /repos/{owner}/{repo}/__test_core__/mutate",
		Status:   0,
		Delay:    20 * time.Millisecond,
		Times:    1,
	})
	start = time.Now()
	resp, _ = coreDoRequest(t, f2, http.MethodPost, "/repos/acme/project/__test_core__/mutate", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delay-only fault status = %d, want 200", resp.StatusCode)
	}
	if elapsed := time.Since(start); elapsed < 20*time.Millisecond {
		t.Fatalf("delay-only fault returned after %v, want at least 20ms", elapsed)
	}
	if got := f2.store.pushRestrictionFor("__test_marker__"); got != "mutated" {
		t.Fatalf("delay-only fault skipped handler: %q", got)
	}

	f3 := newCoreTestFake(t, nil)
	f3.Inject(Fault{
		Endpoint: "POST /repos/{owner}/{repo}/__test_core__/mutate",
		Status:   http.StatusInternalServerError,
		Delay:    time.Second,
		Times:    1,
	})
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, f3.URL()+"/repos/acme/project/__test_core__/mutate", nil)
		if err != nil {
			result <- err
			return
		}
		resp, err := newCoreHTTPClient().Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		result <- err
	}()
	coreWaitForRecordedRequests(t, f3, 1)
	cancelStart := time.Now()
	cancel()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("canceled request returned no error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled request did not return promptly")
	}
	elapsed = time.Since(cancelStart)
	f3.Close()
	if elapsed > 500*time.Millisecond {
		t.Fatalf("canceled delayed request took %v to stop", elapsed)
	}
	if got := f3.store.pushRestrictionFor("__test_marker__"); got != "" {
		t.Fatalf("canceled delayed request executed side effect: %q", got)
	}
	if left := f3.UnconsumedFaults(); len(left) != 0 {
		t.Fatalf("canceled request left faults unconsumed: %+v", left)
	}
}

// TestFaultApplyThenFailExecutesHandlerBeforeFailure checks that an ApplyThenFail fault runs the handler before returning its failure response.
func TestFaultApplyThenFailExecutesHandlerBeforeFailure(t *testing.T) {
	f := newCoreTestFake(t, nil)
	f.Inject(Fault{
		Endpoint:      "POST /repos/{owner}/{repo}/__test_core__/mutate",
		Status:        http.StatusInternalServerError,
		ApplyThenFail: true,
		Times:         1,
	})
	resp, _ := coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/mutate", nil, nil)
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("apply-then-fail status = %d, want 500", resp.StatusCode)
	}
	if got := f.store.pushRestrictionFor("__test_marker__"); got != "mutated" {
		t.Fatalf("apply-then-fail skipped side effect: %q", got)
	}
	resp, _ = coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/mutate", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("second request status = %d, want 200", resp.StatusCode)
	}
	requests := f.Requests()
	if requests[0].Status != http.StatusInternalServerError || requests[1].Status != http.StatusOK {
		t.Fatalf("recorded statuses = %d, %d", requests[0].Status, requests[1].Status)
	}
}

// TestHooksRunBeforeAndAfterSideEffectsWithoutHoldingLocks checks hook ordering around side effects, endpoint matching and lock freedom.
func TestHooksRunBeforeAndAfterSideEffectsWithoutHoldingLocks(t *testing.T) {
	f := newCoreTestFake(t, nil)
	var mu sync.Mutex
	var events []string
	record := func(event string) {
		mu.Lock()
		events = append(events, event)
		mu.Unlock()
	}
	f.KillOn("post /repos/{owner}/{repo}/__test_core__/mutate", func() {
		marker := f.store.pushRestrictionFor("__test_marker__")
		record(fmt.Sprintf("before:%s:%d", marker, len(f.Requests())))
	})
	f.KillAt("POST /repos/acme/project/__test_core__/mutate", HookAfter, func() {
		marker := f.store.pushRestrictionFor("__test_marker__")
		f.SetPushRestriction("__hook__", marker)
		record(fmt.Sprintf("after:%s:%d", marker, len(f.Requests())))
	})
	var unmatched int32
	f.KillOn("GET /repos/{owner}/{repo}/__test_core__/single", func() {
		atomic.AddInt32(&unmatched, 1)
	})
	var branchHookCount int32
	f.KillOn("GET /repos/{owner}/{repo}/__test_core__/branch/{branch}/end", func() {
		atomic.AddInt32(&branchHookCount, 1)
	})

	resp, _ := coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/mutate", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mutate status = %d, want 200", resp.StatusCode)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/branch/train/main/end", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("branch status = %d, want 200", resp.StatusCode)
	}
	mu.Lock()
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	if len(gotEvents) != 2 || gotEvents[0] != "before::1" || gotEvents[1] != "after:mutated:1" {
		t.Fatalf("hook events = %v", gotEvents)
	}
	if atomic.LoadInt32(&unmatched) != 0 {
		t.Fatalf("unmatched hook called %d times", unmatched)
	}
	if atomic.LoadInt32(&branchHookCount) != 1 {
		t.Fatalf("multi-segment hook called %d times, want 1", branchHookCount)
	}
	if got := f.store.pushRestrictionFor("__hook__"); got != "mutated" {
		t.Fatalf("hook side effect marker = %q", got)
	}
}

// TestSetMethodsCopyIsolateAndFillTimes checks setter copying, getter isolation, replacement and clock-filled timestamps.
func TestSetMethodsCopyIsolateAndFillTimes(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t2 := t0.Add(2 * time.Hour)
	clk := newCoreManualClock(t0)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })

	runners := []Runner{{ID: 1, Name: "r1", Status: "online", Labels: []string{"self-hosted"}}}
	f.SetRunners(runners...)
	runners[0].Name = "changed"
	runners[0].Labels[0] = "changed"
	gotRunners := f.store.runnersSnapshot()
	if gotRunners[0].Name != "r1" || gotRunners[0].Labels[0] != "self-hosted" {
		t.Fatalf("runners not copied on set: %+v", gotRunners[0])
	}
	gotRunners[0].Labels[0] = "mutated"
	if fresh := f.store.runnersSnapshot(); fresh[0].Labels[0] != "self-hosted" {
		t.Fatalf("runners not copied on get: %+v", fresh[0])
	}
	f.SetRunners(Runner{ID: 2, Name: "r2", Status: "offline"})
	if got := f.store.runnersSnapshot(); len(got) != 1 || got[0].ID != 2 {
		t.Fatalf("runners replacement = %+v", got)
	}

	labels := []string{"linux"}
	steps := []Step{{Name: "run", Status: "completed", Conclusion: "success"}}
	jobs := []Job{{ID: 10, RunID: 100, Name: "test", Status: "completed", Labels: labels, Steps: steps}}
	f.SetJobs(100, jobs...)
	labels[0] = "changed"
	steps[0].Name = "changed"
	jobs[0].Name = "changed"
	gotJobs := f.store.jobsFor(100)
	if gotJobs[0].Name != "test" || gotJobs[0].Labels[0] != "linux" || gotJobs[0].Steps[0].Name != "run" {
		t.Fatalf("jobs not copied on set: %+v", gotJobs[0])
	}
	gotJobs[0].Labels[0] = "mutated"
	gotJobs[0].Steps[0].Name = "mutated"
	freshJobs := f.store.jobsFor(100)
	if freshJobs[0].Labels[0] != "linux" || freshJobs[0].Steps[0].Name != "run" {
		t.Fatalf("jobs not copied on get: %+v", freshJobs[0])
	}
	f.SetJobs(100, Job{ID: 20, RunID: 100})
	if got := f.store.jobsFor(100); len(got) != 1 || got[0].ID != 20 {
		t.Fatalf("jobs replacement = %+v", got)
	}

	prs := []int{1, 2}
	runs := []WorkflowRun{
		{ID: 100, Name: "ci", Status: "queued", PullRequests: prs},
		{ID: 101, Name: "ci2", Status: "completed", StartedAt: t1, UpdatedAt: t2},
	}
	f.SetWorkflowRuns(runs...)
	prs[0] = 99
	runs[0].Name = "changed"
	gotRuns := f.store.runsSnapshot()
	if len(gotRuns) != 2 {
		t.Fatalf("runs count = %d, want 2", len(gotRuns))
	}
	if gotRuns[0].Name != "ci" || gotRuns[0].PullRequests[0] != 1 {
		t.Fatalf("run not copied on set: %+v", gotRuns[0])
	}
	if !gotRuns[0].StartedAt.Equal(t0) || !gotRuns[0].UpdatedAt.Equal(t0) {
		t.Fatalf("run times not filled: %v %v", gotRuns[0].StartedAt, gotRuns[0].UpdatedAt)
	}
	if !gotRuns[1].StartedAt.Equal(t1) || !gotRuns[1].UpdatedAt.Equal(t2) {
		t.Fatalf("explicit run times changed: %v %v", gotRuns[1].StartedAt, gotRuns[1].UpdatedAt)
	}
	gotRuns[0].PullRequests[0] = 42
	if fresh := f.store.runsSnapshot(); fresh[0].PullRequests[0] != 1 {
		t.Fatalf("run not copied on get: %+v", fresh[0])
	}
	f.SetWorkflowRuns(WorkflowRun{ID: 200})
	if got := f.store.runsSnapshot(); len(got) != 1 || got[0].ID != 200 {
		t.Fatalf("runs replacement = %+v", got)
	}

	checkRuns := []CheckRun{
		{ID: 1, Name: "build", Status: "queued", AppID: 7},
		{ID: 2, Name: "lint", Status: "completed", Conclusion: "success", CheckSuiteID: 9},
		{ID: 3, Name: "test", Status: "completed", Conclusion: "failure", HeadSHA: "other", StartedAt: t1, CompletedAt: t2},
	}
	f.SetChecks("head1", checkRuns...)
	checkRuns[0].Name = "changed"
	gotChecks := f.store.checksFor("head1")
	if len(gotChecks) != 3 {
		t.Fatalf("checks count = %d, want 3", len(gotChecks))
	}
	if gotChecks[0].Name != "build" || gotChecks[0].HeadSHA != "head1" || !gotChecks[0].StartedAt.Equal(t0) {
		t.Fatalf("queued check fill/copy = %+v", gotChecks[0])
	}
	if !gotChecks[0].CompletedAt.IsZero() {
		t.Fatalf("queued check CompletedAt = %v, want zero", gotChecks[0].CompletedAt)
	}
	if gotChecks[1].HeadSHA != "head1" || !gotChecks[1].StartedAt.Equal(t0) || !gotChecks[1].CompletedAt.Equal(t0) {
		t.Fatalf("completed check fill = %+v", gotChecks[1])
	}
	if gotChecks[2].HeadSHA != "other" || !gotChecks[2].StartedAt.Equal(t1) || !gotChecks[2].CompletedAt.Equal(t2) {
		t.Fatalf("explicit check values changed = %+v", gotChecks[2])
	}
	gotChecks[0].Name = "mutated"
	if fresh := f.store.checksFor("head1"); fresh[0].Name != "build" {
		t.Fatalf("checks not copied on get: %+v", fresh[0])
	}
	clk.Set(t1)
	f.CompleteCheck("head1", 1, "success")
	gotChecks = f.store.checksFor("head1")
	if gotChecks[0].Status != "completed" || gotChecks[0].Conclusion != "success" || !gotChecks[0].CompletedAt.Equal(t1) || !gotChecks[0].StartedAt.Equal(t0) {
		t.Fatalf("completed check = %+v", gotChecks[0])
	}
	if gotChecks[1].Conclusion != "success" || gotChecks[2].Conclusion != "failure" {
		t.Fatalf("CompleteCheck changed other checks: %+v", gotChecks)
	}
	f.SetChecks("head1", CheckRun{ID: 9, Name: "only", Status: "queued"})
	if got := f.store.checksFor("head1"); len(got) != 1 || got[0].ID != 9 {
		t.Fatalf("checks replacement = %+v", got)
	}
	if got := f.store.checksFor("head2"); len(got) != 0 {
		t.Fatalf("unexpected checks for head2: %+v", got)
	}

	statuses := []Status{
		{Context: "ci", State: "pending"},
		{Context: "manual", State: "success", CreatedAt: t2},
	}
	f.SetCommitStatuses("head1", statuses...)
	statuses[0].Context = "changed"
	gotStatuses := f.store.statusesFor("head1")
	if len(gotStatuses) != 2 {
		t.Fatalf("statuses count = %d, want 2", len(gotStatuses))
	}
	if gotStatuses[0].Context != "ci" || !gotStatuses[0].CreatedAt.Equal(t1) {
		t.Fatalf("status fill/copy = %+v", gotStatuses[0])
	}
	if !gotStatuses[1].CreatedAt.Equal(t2) {
		t.Fatalf("explicit status time changed = %+v", gotStatuses[1])
	}
	f.SetCommitStatuses("head1", Status{Context: "new", State: "success"})
	if got := f.store.statusesFor("head1"); len(got) != 1 || got[0].Context != "new" {
		t.Fatalf("statuses replacement = %+v", got)
	}

	required := []RequiredCheck{{Context: "build", AppID: 7}, {Context: "lint"}}
	f.SetProtection("main", required...)
	required[0].Context = "changed"
	gotProtection, present := f.store.protectionFor("main")
	if !present || len(gotProtection) != 2 || gotProtection[0].Context != "build" {
		t.Fatalf("protection copy = %+v present=%v", gotProtection, present)
	}
	gotProtection[0].Context = "mutated"
	if fresh, _ := f.store.protectionFor("main"); fresh[0].Context != "build" {
		t.Fatalf("protection get not copied: %+v", fresh[0])
	}
	f.SetProtection("main", RequiredCheck{Context: "only"})
	if got, _ := f.store.protectionFor("main"); len(got) != 1 || got[0].Context != "only" {
		t.Fatalf("protection replacement = %+v", got)
	}
	f.SetProtection("empty")
	if got, present := f.store.protectionFor("empty"); !present || len(got) != 0 {
		t.Fatalf("empty protection = %+v present=%v", got, present)
	}
	if _, present := f.store.protectionFor("release"); present {
		t.Fatal("unset protection reported present")
	}

	f.SetRuleset("main", RequiredCheck{Context: "build", AppID: 7})
	f.SetRuleset("main", RequiredCheck{Context: "test"})
	if got := f.store.rulesetFor("main"); len(got) != 1 || got[0].Context != "test" {
		t.Fatalf("ruleset replacement = %+v", got)
	}
	if got := f.store.rulesetFor("release"); len(got) != 0 {
		t.Fatalf("unset ruleset = %+v, want empty", got)
	}

	f.SetPushRestriction("main", "protected")
	f.SetPushRestriction("release", "protected")
	if got := f.store.pushRestrictionFor("main"); got != "protected" {
		t.Fatalf("push restriction = %q", got)
	}
	f.SetPushRestriction("main", "")
	if got := f.store.pushRestrictionFor("main"); got != "" {
		t.Fatalf("cleared push restriction = %q", got)
	}
	if got := f.store.pushRestrictionFor("release"); got != "protected" {
		t.Fatalf("other push restriction changed: %q", got)
	}

	f.SetJobLog(10, "first log")
	f.SetJobLog(10, "second log")
	if text, ok := f.store.jobLog(10); !ok || text != "second log" {
		t.Fatalf("job log = %q, %v", text, ok)
	}
	if _, ok := f.store.jobLog(404); ok {
		t.Fatal("missing job log reported present")
	}

	f.SetInProgressJobs(2)
	run, inProgressJobs, ok := f.store.syntheticState()
	if !ok || run.Status != "in_progress" || len(inProgressJobs) != 2 {
		t.Fatalf("synthetic state = %+v %d %v", run, len(inProgressJobs), ok)
	}
	for _, job := range inProgressJobs {
		if job.RunID != run.ID || job.Status != "in_progress" {
			t.Fatalf("synthetic job = %+v", job)
		}
	}
	if got := f.store.jobsFor(run.ID); len(got) != 2 {
		t.Fatalf("synthetic jobsFor = %d, want 2", len(got))
	}
	if foundRun, found := f.store.runByID(run.ID); !found || foundRun.Status != "in_progress" {
		t.Fatalf("synthetic runByID = %+v %v", foundRun, found)
	}
	f.SetInProgressJobs(0)
	if _, _, ok := f.store.syntheticState(); ok {
		t.Fatal("synthetic state still present after clearing")
	}
	if got := f.store.jobsFor(run.ID); len(got) != 0 {
		t.Fatalf("synthetic jobs after clearing = %+v", got)
	}
}

// TestCompleteCheckMissingRecordsError checks that completing an unknown check-run records an error without mutating other entries.
func TestCompleteCheckMissingRecordsError(t *testing.T) {
	t0 := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	clk := newCoreManualClock(t0)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	f.SetChecks("head1", CheckRun{ID: 1, Name: "build", Status: "queued"})
	f.SetChecks("head2", CheckRun{ID: 2, Name: "lint", Status: "queued"})

	f.CompleteCheck("head1", 999, "success")
	f.CompleteCheck("head2", 1, "success")
	errs := f.Errors()
	if len(errs) != 2 {
		t.Fatalf("errors count = %d, want 2", len(errs))
	}
	if !strings.Contains(errs[0].Error(), "999") || !strings.Contains(errs[0].Error(), "head1") {
		t.Fatalf("first error = %v", errs[0])
	}
	if !strings.Contains(errs[1].Error(), "head2") || !strings.Contains(errs[1].Error(), "1") {
		t.Fatalf("second error = %v", errs[1])
	}
	errs[0] = nil
	if fresh := f.Errors(); len(fresh) != 2 || fresh[0] == nil {
		t.Fatalf("Errors copy leaked mutation: %v", fresh)
	}
	for _, check := range f.store.checksFor("head1") {
		if check.ID == 1 && check.Status == "completed" {
			t.Fatalf("missing CompleteCheck mutated existing check: %+v", check)
		}
	}
	for _, check := range f.store.checksFor("head2") {
		if check.ID == 2 && check.Status == "completed" {
			t.Fatalf("wrong-head CompleteCheck mutated existing check: %+v", check)
		}
	}
}

// TestClockAdvanceDoesNotChangeCheckState checks that advancing the clock alone leaves check-run state unchanged.
func TestClockAdvanceDoesNotChangeCheckState(t *testing.T) {
	t0 := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	clk := newCoreManualClock(t0)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	f.SetChecks("head", CheckRun{ID: 1, Name: "build", Status: "in_progress"})
	clk.Set(t0.Add(4 * time.Hour))
	checks := f.store.checksFor("head")
	if checks[0].Status != "in_progress" || checks[0].Conclusion != "" || !checks[0].StartedAt.Equal(t0) {
		t.Fatalf("clock change altered check: %+v", checks[0])
	}
	if !checks[0].CompletedAt.IsZero() {
		t.Fatalf("in-progress check completed without CompleteCheck: %+v", checks[0])
	}
}

// TestInProgressJobsSyntheticRunFiltering checks when the synthetic in-progress run appears and how run filters affect it.
func TestInProgressJobsSyntheticRunFiltering(t *testing.T) {
	t0 := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	clk := newCoreManualClock(t0)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	f.SetWorkflowRuns(
		WorkflowRun{ID: 300, Name: "ci", Event: "push", Status: "in_progress", HeadSHA: "head1"},
		WorkflowRun{ID: 301, Name: "ci", Event: "push", Status: "completed", Conclusion: "success", HeadSHA: "head1"},
	)
	f.SetInProgressJobs(2)

	byStatus := f.store.runsMatching("", "", "in_progress")
	if len(byStatus) != 2 || byStatus[0].ID != 300 || byStatus[1].Status != "in_progress" || byStatus[1].HeadSHA != "" {
		t.Fatalf("status-filtered runs = %+v", byStatus)
	}
	if queued := f.store.runsMatching("", "", "queued"); len(queued) != 0 {
		t.Fatalf("queued runs = %+v, want empty", queued)
	}
	byHead := f.store.runsMatching("head1", "", "in_progress")
	if len(byHead) != 1 || byHead[0].ID != 300 {
		t.Fatalf("head-filtered runs = %+v", byHead)
	}
	byEvent := f.store.runsMatching("", "push", "in_progress")
	if len(byEvent) != 1 || byEvent[0].ID != 300 {
		t.Fatalf("event-filtered runs = %+v", byEvent)
	}
	if all := f.store.runsMatching("", "", ""); len(all) != 2 || all[0].ID != 300 || all[1].ID != 301 {
		t.Fatalf("unfiltered runs = %+v", all)
	}
	syntheticRun, jobs, ok := f.store.syntheticState()
	if !ok || len(jobs) != 2 || syntheticRun.Status != "in_progress" || !syntheticRun.StartedAt.Equal(t0) {
		t.Fatalf("synthetic state = %+v jobs=%d ok=%v", syntheticRun, len(jobs), ok)
	}
}

// TestRerunAndCancelStoreSemantics checks rerun reset and cancellation state transitions at the store level.
func TestRerunAndCancelStoreSemantics(t *testing.T) {
	t0 := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	clk := newCoreManualClock(t0)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	f.SetWorkflowRuns(
		WorkflowRun{ID: 100, Name: "ci", Status: "completed", Conclusion: "failure", CheckSuiteID: 7, RunAttempt: 1, StartedAt: t0, UpdatedAt: t0},
		WorkflowRun{ID: 101, Name: "ci", Status: "in_progress", CheckSuiteID: 8, RunAttempt: 1, StartedAt: t0, UpdatedAt: t0},
		WorkflowRun{ID: 102, Name: "ci", Status: "completed", Conclusion: "success", CheckSuiteID: 9, RunAttempt: 1, StartedAt: t0, UpdatedAt: t0},
	)
	f.SetChecks("head",
		CheckRun{ID: 1, Name: "build", Status: "completed", Conclusion: "failure", CheckSuiteID: 7, StartedAt: t0, CompletedAt: t1},
		CheckRun{ID: 2, Name: "lint", Status: "completed", Conclusion: "success", CheckSuiteID: 7, StartedAt: t0, CompletedAt: t1},
		CheckRun{ID: 3, Name: "test", Status: "completed", Conclusion: "timed_out", CheckSuiteID: 7, StartedAt: t0, CompletedAt: t1},
		CheckRun{ID: 4, Name: "other", Status: "completed", Conclusion: "failure", CheckSuiteID: 8, StartedAt: t0, CompletedAt: t1},
	)
	f.SetJobs(100,
		Job{ID: 10, RunID: 100, Status: "completed", Conclusion: "failure"},
		Job{ID: 11, RunID: 100, Status: "completed", Conclusion: "success"},
		Job{ID: 12, RunID: 100, Status: "completed", Conclusion: "cancelled"},
		Job{ID: 13, RunID: 100, Status: "completed", Conclusion: "timed_out"},
	)
	f.SetJobs(101,
		Job{ID: 20, RunID: 101, Status: "in_progress", Conclusion: ""},
		Job{ID: 21, RunID: 101, Status: "queued", Conclusion: ""},
		Job{ID: 22, RunID: 101, Status: "completed", Conclusion: "success"},
	)

	clk.Set(t1)
	run, ok := f.store.rerunFailedJobs(100, t1)
	if !ok {
		t.Fatal("rerun did not find run 100")
	}
	if run.RunAttempt != 2 || run.Status != "queued" || run.Conclusion != "" || !run.StartedAt.Equal(t1) || !run.UpdatedAt.Equal(t1) {
		t.Fatalf("rerun run state = %+v", run)
	}
	if _, ok := f.store.rerunFailedJobs(999, t1); ok {
		t.Fatal("rerun found missing run")
	}
	jobs := f.store.jobsFor(100)
	wantJobStatus := map[int64]string{10: "queued", 11: "completed", 12: "queued", 13: "queued"}
	for _, job := range jobs {
		if job.Status != wantJobStatus[job.ID] {
			t.Fatalf("job %d status = %q, want %q", job.ID, job.Status, wantJobStatus[job.ID])
		}
		if job.ID == 10 || job.ID == 12 || job.ID == 13 {
			if job.Conclusion != "" {
				t.Fatalf("failed job %d conclusion = %q", job.ID, job.Conclusion)
			}
		}
		if job.ID == 11 && job.Conclusion != "success" {
			t.Fatalf("successful job changed: %+v", job)
		}
	}
	checks := f.store.checksFor("head")
	byID := map[int64]CheckRun{}
	for _, check := range checks {
		byID[check.ID] = check
	}
	for _, id := range []int64{1, 3} {
		check := byID[id]
		if check.Status != "queued" || check.Conclusion != "" || !check.CompletedAt.IsZero() || !check.StartedAt.Equal(t1) {
			t.Fatalf("failed check %d not reset: %+v", id, check)
		}
	}
	if check := byID[2]; check.Status != "completed" || check.Conclusion != "success" || !check.CompletedAt.Equal(t1) {
		t.Fatalf("successful check changed: %+v", check)
	}
	if check := byID[4]; check.Conclusion != "failure" || !check.CompletedAt.Equal(t1) {
		t.Fatalf("other-suite check changed: %+v", check)
	}

	clk.Set(t1.Add(time.Minute))
	found, finished := f.store.cancelRun(101, t1.Add(time.Minute))
	if !found || finished {
		t.Fatalf("cancel in-progress run = found=%v finished=%v", found, finished)
	}
	cancelledRun, _ := f.store.runByID(101)
	if cancelledRun.Status != "completed" || cancelledRun.Conclusion != "cancelled" || !cancelledRun.UpdatedAt.Equal(t1.Add(time.Minute)) {
		t.Fatalf("cancelled run = %+v", cancelledRun)
	}
	cancelledJobs := f.store.jobsFor(101)
	if cancelledJobs[0].Status != "completed" || cancelledJobs[0].Conclusion != "cancelled" {
		t.Fatalf("in-progress job after cancel = %+v", cancelledJobs[0])
	}
	if cancelledJobs[1].Status != "queued" || cancelledJobs[1].Conclusion != "" {
		t.Fatalf("queued job after cancel = %+v", cancelledJobs[1])
	}
	if cancelledJobs[2].Status != "completed" || cancelledJobs[2].Conclusion != "success" {
		t.Fatalf("completed job after cancel = %+v", cancelledJobs[2])
	}
	found, finished = f.store.cancelRun(102, t1.Add(2*time.Minute))
	if !found || !finished {
		t.Fatalf("cancel completed run = found=%v finished=%v", found, finished)
	}
	completedRun, _ := f.store.runByID(102)
	if completedRun.Status != "completed" || completedRun.Conclusion != "success" {
		t.Fatalf("finished cancel changed run: %+v", completedRun)
	}
	if found, _ := f.store.cancelRun(999, t1); found {
		t.Fatal("cancel found missing run")
	}
}

// TestHooksAfterOnlyRunWhenHandlerApplies checks after-hooks run for successful and apply-then-fail handlers but not rejected responses.
func TestHooksAfterOnlyRunWhenHandlerApplies(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		f := newCoreTestFake(t, nil)
		var before, after int32
		f.KillAt("POST /repos/{owner}/{repo}/__test_core__/mutate", HookBefore, func() {
			atomic.AddInt32(&before, 1)
		})
		f.KillAt("POST /repos/{owner}/{repo}/__test_core__/mutate", HookAfter, func() {
			atomic.AddInt32(&after, 1)
		})
		resp, _ := coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/mutate", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("mutate status = %d, want 200", resp.StatusCode)
		}
		if atomic.LoadInt32(&before) != 1 || atomic.LoadInt32(&after) != 1 {
			t.Fatalf("success hook counts before=%d after=%d, want 1/1", before, after)
		}
	})

	t.Run("apply-then-fail", func(t *testing.T) {
		f := newCoreTestFake(t, nil)
		var after int32
		f.KillAt("POST /repos/{owner}/{repo}/__test_core__/mutate", HookAfter, func() {
			atomic.AddInt32(&after, 1)
		})
		f.Inject(Fault{
			Endpoint:      "POST /repos/{owner}/{repo}/__test_core__/mutate",
			Status:        http.StatusServiceUnavailable,
			ApplyThenFail: true,
			Times:         1,
		})
		resp, _ := coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/mutate", nil, nil)
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("apply-then-fail status = %d, want 503", resp.StatusCode)
		}
		if atomic.LoadInt32(&after) != 1 {
			t.Fatalf("apply-then-fail after hook count = %d, want 1", after)
		}
		if got := f.store.pushRestrictionFor("__test_marker__"); got != "mutated" {
			t.Fatalf("apply-then-fail side effect = %q, want mutated", got)
		}
	})

	t.Run("rejected", func(t *testing.T) {
		f := newCoreTestFake(t, nil)
		var before, after int32
		f.KillAt("POST /repos/{owner}/{repo}/__test_core__/reject", HookBefore, func() {
			atomic.AddInt32(&before, 1)
		})
		f.KillAt("POST /repos/{owner}/{repo}/__test_core__/reject", HookAfter, func() {
			atomic.AddInt32(&after, 1)
		})
		resp, _ := coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/__test_core__/reject", []byte(`{}`), nil)
		if resp.StatusCode != http.StatusUnprocessableEntity {
			t.Fatalf("reject status = %d, want 422", resp.StatusCode)
		}
		if atomic.LoadInt32(&before) != 1 || atomic.LoadInt32(&after) != 0 {
			t.Fatalf("rejected hook counts before=%d after=%d, want 1/0", before, after)
		}
	})
}

// TestRemoteHeadRecordsReporterError checks that a remote reporting a failure through LastRemoteError records an error and reports absence.
func TestRemoteHeadRecordsReporterError(t *testing.T) {
	wantErr := fmt.Errorf("git rev-parse failed")
	f := newCoreTestFake(t, func(cfg *Config) {
		cfg.Remote = &coreTestBrokenRemote{err: wantErr}
	})
	sha, ok, err := f.remoteHead("main")
	if ok || sha != "" || err == nil || err.Error() != wantErr.Error() {
		t.Fatalf("remoteHead = %q,%v,%v, want empty,false,%v", sha, ok, err, wantErr)
	}
	errs := f.Errors()
	if len(errs) != 1 || errs[0].Error() != wantErr.Error() {
		t.Fatalf("recorded errors = %v, want [%v]", errs, wantErr)
	}
}

// TestSyntheticInProgressIDsAvoidScriptedCollisions checks synthetic run and job identifiers never reuse scripted identifiers.
func TestSyntheticInProgressIDsAvoidScriptedCollisions(t *testing.T) {
	t0 := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	clk := newCoreManualClock(t0)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	const scriptedRunID int64 = 1_000_000_000
	const scriptedJobID int64 = 1_000_000_001
	f.SetWorkflowRuns(WorkflowRun{ID: scriptedRunID, Name: "scripted", Status: "in_progress"})
	f.SetJobs(scriptedRunID, Job{ID: scriptedJobID, RunID: scriptedRunID, Name: "scripted-job", Status: "queued"})
	f.SetInProgressJobs(2)

	syntheticRun, jobs, ok := f.store.syntheticState()
	if !ok || len(jobs) != 2 {
		t.Fatalf("synthetic state = %+v jobs=%d ok=%v", syntheticRun, len(jobs), ok)
	}
	if syntheticRun.ID == scriptedRunID || syntheticRun.ID == scriptedJobID {
		t.Fatalf("synthetic run ID %d collides with scripted IDs %d/%d", syntheticRun.ID, scriptedRunID, scriptedJobID)
	}
	seenJobIDs := map[int64]bool{}
	for _, job := range jobs {
		if job.RunID != syntheticRun.ID {
			t.Fatalf("synthetic job run_id = %d, want %d", job.RunID, syntheticRun.ID)
		}
		if job.ID == scriptedRunID || job.ID == scriptedJobID || seenJobIDs[job.ID] {
			t.Fatalf("synthetic job ID %d collides", job.ID)
		}
		seenJobIDs[job.ID] = true
	}
	if got := f.store.jobsFor(syntheticRun.ID); len(got) != 2 {
		t.Fatalf("synthetic jobsFor = %d, want 2", len(got))
	}
	if got := f.store.jobsFor(scriptedRunID); len(got) != 1 || got[0].ID != scriptedJobID {
		t.Fatalf("scripted jobsFor = %+v, want scripted job", got)
	}
	if got, found := f.store.runByID(syntheticRun.ID); !found || got.Name != "in-progress" {
		t.Fatalf("runByID synthetic = %+v found=%v", got, found)
	}
	if got, found := f.store.runByID(scriptedRunID); !found || got.Name != "scripted" {
		t.Fatalf("runByID scripted = %+v found=%v", got, found)
	}
	matching := f.store.runsMatching("", "", "in_progress")
	if len(matching) != 2 || matching[0].ID != scriptedRunID || matching[1].ID != syntheticRun.ID {
		t.Fatalf("status matching runs = %+v, want scripted then synthetic", matching)
	}
}
