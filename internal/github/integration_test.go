package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestIntegrationWalkthrough checks cache, gate, and write behavior across a multi-tick walkthrough.
func TestIntegrationWalkthrough(t *testing.T) {
	const (
		protectionPath = "/repos/owner/repo/branches/main/protection"
		rulesetPath    = "/repos/owner/repo/rules/branches/main"
		checksHPath    = "/repos/owner/repo/commits/H/check-runs"
		checksH2Path   = "/repos/owner/repo/commits/H2/check-runs"
		headMainPath   = "/repos/owner/repo/git/ref/heads/main"
		updateRefPath  = "/repos/owner/repo/git/refs/heads/main"
	)
	ctx := context.Background()
	clock := newIntegrationClock()
	after := newIntegrationAfter(clock, false)
	srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case protectionPath:
			const etag = `"E1"`
			w.Header().Set("ETag", etag)
			if r.Header.Get("If-None-Match") == etag {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			integrationWriteJSON(w, http.StatusOK, `{"required_status_checks":{"checks":[{"context":"unit","app_id":0},{"context":"lint","app_id":0}]}}`)
		case rulesetPath:
			integrationWriteJSON(w, http.StatusNotFound, `{"message":"Not Found"}`)
		case checksHPath:
			switch r.URL.Query().Get("check_name") {
			case "unit":
				const etag = `"E2-unit"`
				w.Header().Set("ETag", etag)
				if r.Header.Get("If-None-Match") == etag {
					w.WriteHeader(http.StatusNotModified)
					return
				}
				integrationWriteJSON(w, http.StatusOK, `{"total_count":1,"check_runs":[{"id":101,"name":"unit","status":"completed","conclusion":"success","head_sha":"H","app":{"id":7},"check_suite":{"id":55},"started_at":"2026-01-01T00:00:00Z","completed_at":"2026-01-01T00:01:00Z"}]}`)
			case "lint":
				ifNone := r.Header.Get("If-None-Match")
				if ifNone == `"E2-lint"` {
					w.Header().Set("ETag", `"E3"`)
					integrationWriteJSON(w, http.StatusOK, `{"total_count":1,"check_runs":[{"id":102,"name":"lint","status":"completed","conclusion":"success","head_sha":"H","app":{"id":7},"check_suite":{"id":55},"started_at":"2026-01-01T00:00:00Z","completed_at":"2026-01-01T00:02:00Z"}]}`)
					return
				}
				if ifNone == `"E3"` {
					w.Header().Set("ETag", `"E3"`)
					w.WriteHeader(http.StatusNotModified)
					return
				}
				w.Header().Set("ETag", `"E2-lint"`)
				integrationWriteJSON(w, http.StatusOK, `{"total_count":1,"check_runs":[{"id":102,"name":"lint","status":"in_progress","conclusion":"","head_sha":"H","app":{"id":7},"check_suite":{"id":55},"started_at":"2026-01-01T00:00:00Z"}]}`)
			default:
				integrationWriteJSON(w, http.StatusBadRequest, `{"message":"missing check_name"}`)
			}
		case checksH2Path:
			w.Header().Set("X-RateLimit-Limit", "5000")
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(clock.Now().Unix()+30, 10))
			integrationWriteJSON(w, http.StatusForbidden, `{"message":"API rate limit exceeded"}`)
		case headMainPath:
			const etag = `"head-E"`
			if r.Header.Get("If-None-Match") == etag {
				w.Header().Set("ETag", etag)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", etag)
			w.Header().Set("X-RateLimit-Limit", "5000")
			w.Header().Set("X-RateLimit-Remaining", "4321")
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(clock.Now().Unix()+120, 10))
			integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"H"}}`)
		case updateRefPath:
			if r.Method != http.MethodPatch {
				integrationWriteJSON(w, http.StatusMethodNotAllowed, `{"message":"unexpected method"}`)
				return
			}
			integrationWriteJSON(w, http.StatusOK, `{"ref":"refs/heads/main","object":{"sha":"H"}}`)
		default:
			integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected path"}`)
		}
	})
	f := newIntegrationFactory(t, srv, clock, after, nil)
	wantRequired := RequiredChecks{
		Checks:  []RequiredCheck{{Context: "unit"}, {Context: "lint"}},
		Sources: []string{"branch_protection"},
	}
	checkFilter := CheckFilter{Checks: []RequiredCheck{{Context: "unit"}, {Context: "lint"}}}

	view1 := f.View("main")
	required, err := view1.RequiredChecks(ctx, "main")
	if err != nil {
		t.Fatalf("tick 1 RequiredChecks() error = %v, want nil", err)
	}
	if !reflect.DeepEqual(required, wantRequired) {
		t.Fatalf("tick 1 RequiredChecks() = %#v, want %#v", required, wantRequired)
	}
	checks1, err := view1.CheckRuns(ctx, "H", checkFilter)
	if err != nil {
		t.Fatalf("tick 1 CheckRuns() error = %v, want nil", err)
	}
	if len(checks1) != 2 ||
		checks1[0].Name != "unit" || checks1[0].Status != "completed" || checks1[0].Conclusion != "success" ||
		checks1[0].AppID != 7 || checks1[0].CheckSuiteID != 55 || checks1[0].HeadSHA != "H" {
		t.Fatalf("tick 1 CheckRuns()[0] = %#v, want completed unit check run", checks1)
	}
	if checks1[1].Name != "lint" || checks1[1].Status != "in_progress" || checks1[1].Conclusion != "" {
		t.Fatalf("tick 1 CheckRuns()[1] = %#v, want in-progress lint check run", checks1[1])
	}
	if srv.count() != 4 {
		t.Fatalf("requests after tick 1 = %d, want 4", srv.count())
	}

	view2 := f.View("main")
	required2, err := view2.RequiredChecks(ctx, "main")
	if err != nil {
		t.Fatalf("tick 2 RequiredChecks() error = %v, want nil", err)
	}
	if !reflect.DeepEqual(required2, wantRequired) {
		t.Fatalf("tick 2 RequiredChecks() = %#v, want %#v", required2, wantRequired)
	}
	protectionReqs := srv.snapshotPath(protectionPath)
	if len(protectionReqs) != 2 {
		t.Fatalf("protection requests after tick 2 = %d, want 2", len(protectionReqs))
	}
	if got := integrationStatuses(protectionReqs); !reflect.DeepEqual(got, []int{http.StatusOK, http.StatusNotModified}) {
		t.Fatalf("protection statuses = %v, want [200 304]", got)
	}
	if got := protectionReqs[1].header.Get("If-None-Match"); got != `"E1"` {
		t.Fatalf("second protection If-None-Match = %q, want E1", got)
	}
	protection200 := 0
	for _, req := range protectionReqs {
		if req.status == http.StatusOK {
			protection200++
		}
	}
	if protection200 != 1 {
		t.Fatalf("protection 200 responses = %d, want 1", protection200)
	}
	rulesetReqs := srv.snapshotPath(rulesetPath)
	if len(rulesetReqs) != 2 {
		t.Fatalf("ruleset requests after tick 2 = %d, want 2", len(rulesetReqs))
	}
	if got := integrationStatuses(rulesetReqs); !reflect.DeepEqual(got, []int{http.StatusNotFound, http.StatusNotFound}) {
		t.Fatalf("ruleset statuses = %v, want [404 404]", got)
	}

	checks2, err := view2.CheckRuns(ctx, "H", checkFilter)
	if err != nil {
		t.Fatalf("tick 2 CheckRuns() error = %v, want nil", err)
	}
	if len(checks2) != 2 ||
		checks2[0].Name != "unit" || checks2[0].Status != "completed" || checks2[0].Conclusion != "success" {
		t.Fatalf("tick 2 CheckRuns()[0] = %#v, want cached unit success", checks2)
	}
	if checks2[1].Name != "lint" || checks2[1].Status != "completed" || checks2[1].Conclusion != "success" {
		t.Fatalf("tick 2 CheckRuns()[1] = %#v, want completed lint success", checks2[1])
	}
	if srv.count() != 8 {
		t.Fatalf("requests after tick 2 = %d, want 8", srv.count())
	}

	checks3, err := view2.CheckRuns(ctx, "H", checkFilter)
	if err != nil {
		t.Fatalf("tick 3 CheckRuns() error = %v, want nil", err)
	}
	if len(checks3) != 2 || checks3[0].Conclusion != "success" || checks3[1].Status != "completed" || checks3[1].Conclusion != "success" {
		t.Fatalf("tick 3 CheckRuns() = %#v, want cached completed checks", checks3)
	}
	checkReqs := srv.snapshotPath(checksHPath)
	if got := integrationStatuses(checkReqs); !reflect.DeepEqual(got, []int{
		http.StatusOK, http.StatusOK, http.StatusNotModified, http.StatusOK, http.StatusNotModified, http.StatusNotModified,
	}) {
		t.Fatalf("check-run statuses = %v, want [200 200 304 200 304 304]", got)
	}
	if got := integrationConditionals(checkReqs); !reflect.DeepEqual(got, []string{
		"", "", `"E2-unit"`, `"E2-lint"`, `"E2-unit"`, `"E3"`,
	}) {
		t.Fatalf("check-run If-None-Match = %v, want [\"\" \"\" E2-unit E2-lint E2-unit E3]", got)
	}
	if srv.count() != 10 {
		t.Fatalf("requests after tick 3 = %d, want 10", srv.count())
	}

	view3 := f.View("main")
	head, err := view3.BranchHead(ctx, "main")
	if err != nil || head != "H" {
		t.Fatalf("BranchHead(main) = (%q, %v), want (H, nil)", head, err)
	}
	gateBefore := integrationGateSnapshot(f)
	if gateBefore.remaining != 4321 || gateBefore.resetAt != time.Unix(clock.Now().Unix()+120, 0) || gateBefore.resetPending || gateBefore.backoffAttempt != 0 {
		t.Fatalf("gate state after seeding = %+v, want remaining 4321 with future reset", gateBefore)
	}
	if waits := after.recorded(); len(waits) != 0 {
		t.Fatalf("gate waits before UpdateRef = %v, want none", waits)
	}

	beforeUpdate := srv.count()
	if err := view3.UpdateRef(ctx, "main", "H"); err != nil {
		t.Fatalf("UpdateRef() error = %v, want nil", err)
	}
	if srv.count() != beforeUpdate+1 {
		t.Fatalf("requests after UpdateRef = %d, want %d", srv.count(), beforeUpdate+1)
	}
	gateAfter := integrationGateSnapshot(f)
	if gateAfter.tokens != gateBefore.tokens-1 {
		t.Fatalf("gate tokens after UpdateRef = %v, want %v", gateAfter.tokens, gateBefore.tokens-1)
	}
	gateAfter.tokens = gateBefore.tokens
	if gateAfter != gateBefore {
		t.Fatalf("gate changed across UpdateRef: before=%+v after=%+v", gateBefore, gateAfter)
	}
	updateReqs := srv.snapshotPath(updateRefPath)
	if len(updateReqs) != 1 || updateReqs[0].method != http.MethodPatch || updateReqs[0].status != http.StatusOK {
		t.Fatalf("UpdateRef requests = %+v, want one successful PATCH", updateReqs)
	}
	if got := updateReqs[0].header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("UpdateRef Content-Type = %q, want application/json", got)
	}
	var updateBody struct {
		SHA   string `json:"sha"`
		Force bool   `json:"force"`
	}
	if err := json.Unmarshal([]byte(updateReqs[0].body), &updateBody); err != nil {
		t.Fatalf("decode UpdateRef body %q: %v", updateReqs[0].body, err)
	}
	if updateBody.SHA != "H" || updateBody.Force {
		t.Fatalf("UpdateRef body = %+v, want sha H and force false", updateBody)
	}

	headAfter, err := view3.BranchHead(ctx, "main")
	if err != nil || headAfter != "H" {
		t.Fatalf("BranchHead(main) after UpdateRef = (%q, %v), want (H, nil)", headAfter, err)
	}
	headReqs := srv.snapshotPath(headMainPath)
	if len(headReqs) != 2 || headReqs[1].status != http.StatusNotModified || headReqs[1].header.Get("If-None-Match") != `"head-E"` {
		t.Fatalf("head requests after UpdateRef = %+v, want cached 304", headReqs)
	}
	if srv.count() != 13 {
		t.Fatalf("requests after post-UpdateRef BranchHead = %d, want 13", srv.count())
	}

	view4 := f.View("main")
	_, err = view4.CheckRuns(ctx, "H2", CheckFilter{Checks: []RequiredCheck{{Context: "unit"}}})
	if kind, ok := KindOf(err); !ok || kind != RateLimited {
		t.Fatalf("rate-limited CheckRuns error = %v, want rate-limited", err)
	}
	var rateErr *Error
	if !errors.As(err, &rateErr) {
		t.Fatalf("rate-limited error %T does not contain *Error", err)
	}
	if rateErr.Status != http.StatusForbidden {
		t.Fatalf("rate-limited Status = %d, want 403", rateErr.Status)
	}
	wantReset := time.Unix(clock.Now().Unix()+30, 0)
	if rateErr.ResetAt != wantReset {
		t.Fatalf("rate-limited ResetAt = %v, want %v", rateErr.ResetAt, wantReset)
	}
	if srv.count() != 14 {
		t.Fatalf("requests after 403 response = %d, want 14", srv.count())
	}
	if waits := after.recorded(); len(waits) != 0 {
		t.Fatalf("gate waits after 403 response = %v, want none in same call", waits)
	}

	waitCtx, cancelWait := context.WithCancel(ctx)
	defer cancelWait()
	waitErrCh := make(chan error, 1)
	view5 := f.View("main")
	go func() {
		_, waitErr := view5.BranchHead(waitCtx, "main")
		waitErrCh <- waitErr
	}()
	waitDuration := after.nextCall(t)
	if waitDuration != 30*time.Second {
		t.Fatalf("wait during primary rate limit = %v, want 30s", waitDuration)
	}
	if srv.count() != 14 {
		t.Fatalf("HTTP requests during rate-limit wait = %d, want 14", srv.count())
	}
	cancelWait()
	select {
	case waitErr := <-waitErrCh:
		if !errors.Is(waitErr, context.Canceled) {
			t.Fatalf("canceled gate wait error = %v, want context.Canceled", waitErr)
		}
		if _, ok := KindOf(waitErr); ok {
			t.Fatalf("canceled gate wait error = %v, must not be a github *Error", waitErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for canceled gate waiter to return")
	}
	if srv.count() != 14 {
		t.Fatalf("HTTP requests after canceled gate wait = %d, want 14", srv.count())
	}

	clock.Advance(30 * time.Second)
	view6 := f.View("main")
	recoveredHead, err := view6.BranchHead(ctx, "main")
	if err != nil || recoveredHead != "H" {
		t.Fatalf("BranchHead(main) after rate-limit reset = (%q, %v), want (H, nil)", recoveredHead, err)
	}
	if srv.count() != 15 {
		t.Fatalf("requests after recovery poll = %d, want 15", srv.count())
	}
	allReqs := srv.snapshot()
	last := allReqs[len(allReqs)-1]
	if last.path != headMainPath || last.status != http.StatusNotModified || last.header.Get("If-None-Match") != `"head-E"` {
		t.Fatalf("recovery poll request = %+v, want cached head 304", last)
	}
	headReqs = srv.snapshotPath(headMainPath)
	if got := integrationStatuses(headReqs); !reflect.DeepEqual(got, []int{http.StatusOK, http.StatusNotModified, http.StatusNotModified}) {
		t.Fatalf("head statuses = %v, want [200 304 304]", got)
	}
	if got := integrationConditionals(headReqs); !reflect.DeepEqual(got, []string{"", `"head-E"`, `"head-E"`}) {
		t.Fatalf("head If-None-Match = %v, want [\"\" head-E head-E]", got)
	}
	head200 := 0
	for _, req := range headReqs {
		if req.status == http.StatusOK {
			head200++
		}
	}
	if head200 != 1 {
		t.Fatalf("head 200 responses = %d, want 1", head200)
	}
	if waits := after.recorded(); !reflect.DeepEqual(waits, []time.Duration{30 * time.Second}) {
		t.Fatalf("gate waits = %v, want [30s]", waits)
	}
}

// TestIntegrationSharedCacheAndPerViewTicks checks views share the ETag cache while keeping independent tick counters.
func TestIntegrationSharedCacheAndPerViewTicks(t *testing.T) {
	const (
		headPath = "/repos/owner/repo/git/ref/heads/main"
		etag     = `"shared-head"`
	)
	ctx := context.Background()
	clock := newIntegrationClock()
	after := newIntegrationAfter(clock, false)
	srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != headPath {
			integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected path"}`)
			return
		}
		w.Header().Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"shared-sha"}}`)
	})
	f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
		cfg.Budget = Budget{perTick: 2, limit: 1000, reserve: 10}
	})
	viewA := f.View("a")
	viewB := f.View("b")

	checkHead := func(view Client, label string) string {
		t.Helper()
		sha, err := view.BranchHead(ctx, "main")
		if err != nil {
			t.Fatalf("%s BranchHead() error = %v, want nil", label, err)
		}
		if sha != "shared-sha" {
			t.Fatalf("%s BranchHead() = %q, want shared-sha", label, sha)
		}
		return sha
	}
	checkBudgetRejected := func(view Client, label string) {
		t.Helper()
		before := srv.count()
		_, err := view.BranchHead(ctx, "main")
		if kind, ok := KindOf(err); !ok || kind != RateLimited {
			t.Fatalf("%s BranchHead() error = %v, want rate-limited", label, err)
		}
		if srv.count() != before {
			t.Fatalf("%s budget rejection sent HTTP request: count %d -> %d", label, before, srv.count())
		}
	}

	checkHead(viewA, "view A first")
	checkHead(viewB, "view B cached")
	checkHead(viewA, "view A second")
	checkBudgetRejected(viewA, "view A exhausted")
	checkHead(viewB, "view B independent")
	checkBudgetRejected(viewB, "view B exhausted")
	fresh := f.View("a")
	checkHead(fresh, "fresh view")

	reqs := srv.snapshot()
	if got := integrationStatuses(reqs); !reflect.DeepEqual(got, []int{200, 304, 304, 304, 304}) {
		t.Fatalf("statuses = %v, want [200 304 304 304 304]", got)
	}
	if got := integrationConditionals(reqs); !reflect.DeepEqual(got, []string{"", etag, etag, etag, etag}) {
		t.Fatalf("If-None-Match = %v, want empty then shared ETag", got)
	}
}

// TestIntegrationSharedGateAndBudget checks rate-limit windows and the global budget are shared across views.
func TestIntegrationSharedGateAndBudget(t *testing.T) {
	ctx := context.Background()

	t.Run("shared rate-limit gate waits until reset", func(t *testing.T) {
		const headPath = "/repos/owner/repo/git/ref/heads/main"
		clock := newIntegrationClock()
		after := newIntegrationAfter(clock, false)
		var hits atomic.Int32
		srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != headPath {
				integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected path"}`)
				return
			}
			if hits.Add(1) == 1 {
				w.Header().Set("X-RateLimit-Limit", "5000")
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(clock.Now().Unix()+30, 10))
				integrationWriteJSON(w, http.StatusForbidden, `{"message":"API rate limit exceeded"}`)
				return
			}
			integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"after-reset"}}`)
		})
		f := newIntegrationFactory(t, srv, clock, after, nil)
		viewA := f.View("a")
		_, err := viewA.BranchHead(ctx, "main")
		if kind, ok := KindOf(err); !ok || kind != RateLimited {
			t.Fatalf("view A BranchHead() error = %v, want rate-limited", err)
		}
		wantReset := time.Unix(clock.Now().Unix()+30, 0)
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusForbidden || apiErr.ResetAt != wantReset {
			t.Fatalf("view A error = %#v, want 403 rate-limited reset at %v", err, wantReset)
		}
		if srv.count() != 1 {
			t.Fatalf("requests after 403 = %d, want 1", srv.count())
		}
		if waits := after.recorded(); len(waits) != 0 {
			t.Fatalf("waits after 403 = %v, want none", waits)
		}

		type headResult struct {
			sha string
			err error
		}
		viewB := f.View("b")
		done := make(chan headResult, 1)
		go func() {
			sha, branchErr := viewB.BranchHead(ctx, "main")
			done <- headResult{sha: sha, err: branchErr}
		}()
		wait := after.nextCall(t)
		if wait != 30*time.Second {
			t.Fatalf("shared gate wait = %v, want 30s", wait)
		}
		if srv.count() != 1 {
			t.Fatalf("requests while view B waits = %d, want 1", srv.count())
		}
		after.releaseNext(t)
		select {
		case result := <-done:
			if result.err != nil || result.sha != "after-reset" {
				t.Fatalf("view B BranchHead() = (%q, %v), want (after-reset, nil)", result.sha, result.err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for view B after gate reset")
		}
		if srv.count() != 2 {
			t.Fatalf("requests after view B proceeds = %d, want 2", srv.count())
		}
		if waits := after.recorded(); !reflect.DeepEqual(waits, []time.Duration{30 * time.Second}) {
			t.Fatalf("gate waits = %v, want [30s]", waits)
		}
	})

	t.Run("shared global budget rejects optional reads", func(t *testing.T) {
		clock := newIntegrationClock()
		after := newIntegrationAfter(clock, false)
		srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
			integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"ok"}}`)
		})
		f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
			cfg.Budget = Budget{perTick: 10, limit: 5, reserve: 2}
		})
		viewA := f.View("a")
		for _, branch := range []string{"a", "b", "c"} {
			sha, err := viewA.BranchHead(ctx, branch)
			if err != nil || sha != "ok" {
				t.Fatalf("BranchHead(%q) = (%q, %v), want (ok, nil)", branch, sha, err)
			}
		}
		if srv.count() != 3 {
			t.Fatalf("requests after view A = %d, want 3", srv.count())
		}
		viewB := f.View("b")
		_, err := viewB.BranchHead(ctx, "d")
		if kind, ok := KindOf(err); !ok || kind != RateLimited {
			t.Fatalf("over-budget BranchHead() error = %v, want rate-limited", err)
		}
		if srv.count() != 3 {
			t.Fatalf("shared budget rejection sent HTTP request: requests = %d, want 3", srv.count())
		}
	})
}

// TestIntegrationDiscoverySharesCacheSkipsTick checks discovery reads share the cache without consuming the tick budget.
func TestIntegrationDiscoverySharesCacheSkipsTick(t *testing.T) {
	const (
		runnersPath = "/repos/owner/repo/actions/runners"
		headPath    = "/repos/owner/repo/git/ref/heads/main"
		etag        = `"runners-e1"`
	)
	ctx := context.Background()
	clock := newIntegrationClock()
	after := newIntegrationAfter(clock, false)
	srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case runnersPath:
			w.Header().Set("ETag", etag)
			if r.Header.Get("If-None-Match") == etag {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			integrationWriteJSON(w, http.StatusOK, `{"total_count":1,"runners":[{"id":1,"name":"linux-1","status":"online","busy":true,"labels":[{"name":"linux"}]}]}`)
		case headPath:
			integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"head-sha"}}`)
		default:
			integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected path"}`)
		}
	})
	f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
		cfg.Budget = Budget{perTick: 1, limit: 1000, reserve: 10}
	})
	wantStatus := RunnerStatus{Total: 1, ByLabel: map[string]LabelCount{"linux": {Online: 1, Busy: 1}}}
	viewA := f.View("a")
	for i := 0; i < 2; i++ {
		got, err := viewA.Runners(ctx, nil)
		if err != nil || !reflect.DeepEqual(got, wantStatus) {
			t.Fatalf("view A Runners() call %d = (%#v, %v), want %#v", i+1, got, err, wantStatus)
		}
	}
	viewB := f.View("b")
	got, err := viewB.Runners(ctx, nil)
	if err != nil || !reflect.DeepEqual(got, wantStatus) {
		t.Fatalf("view B Runners() = (%#v, %v), want %#v", got, err, wantStatus)
	}
	runnersReqs := srv.snapshotPath(runnersPath)
	if got := integrationStatuses(runnersReqs); !reflect.DeepEqual(got, []int{200, 304, 304}) {
		t.Fatalf("runner statuses = %v, want [200 304 304]", got)
	}
	if got := integrationConditionals(runnersReqs); !reflect.DeepEqual(got, []string{"", etag, etag}) {
		t.Fatalf("runner If-None-Match = %v, want [\"\" runners-e1 runners-e1]", got)
	}

	head, err := viewA.BranchHead(ctx, "main")
	if err != nil || head != "head-sha" {
		t.Fatalf("view A BranchHead() = (%q, %v), want (head-sha, nil)", head, err)
	}
	if srv.count() != 4 {
		t.Fatalf("requests after first judgment read = %d, want 4", srv.count())
	}
	_, err = viewA.BranchHead(ctx, "main")
	if kind, ok := KindOf(err); !ok || kind != RateLimited {
		t.Fatalf("second judgment read error = %v, want rate-limited", err)
	}
	if srv.count() != 4 {
		t.Fatalf("tick budget rejection sent HTTP request: requests = %d, want 4", srv.count())
	}
}

// TestIntegrationDiscoveryInProgressJobsSharesCacheSkipsTick checks InProgressJobs shares the cache and skips the tick budget.
func TestIntegrationDiscoveryInProgressJobsSharesCacheSkipsTick(t *testing.T) {
	const (
		runsPath = "/repos/owner/repo/actions/runs"
		headPath = "/repos/owner/repo/git/ref/heads/main"
	)
	ctx := context.Background()
	clock := newIntegrationClock()
	after := newIntegrationAfter(clock, false)
	srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case runsPath:
			status := r.URL.Query().Get("status")
			etag := `"` + status + `-e"`
			w.Header().Set("ETag", etag)
			if r.Header.Get("If-None-Match") == etag {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			integrationWriteJSON(w, http.StatusOK, `{"total_count":0,"workflow_runs":[]}`)
		case headPath:
			integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"head-sha"}}`)
		default:
			integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected path"}`)
		}
	})
	f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
		cfg.Budget = Budget{perTick: 1, limit: 1000, reserve: 10}
	})
	viewA := f.View("a")
	if count, err := viewA.InProgressJobs(ctx); err != nil || count != 0 {
		t.Fatalf("view A InProgressJobs() = (%d, %v), want (0, nil)", count, err)
	}
	viewB := f.View("b")
	if count, err := viewB.InProgressJobs(ctx); err != nil || count != 0 {
		t.Fatalf("view B InProgressJobs() = (%d, %v), want (0, nil)", count, err)
	}
	reqs := srv.snapshotPath(runsPath)
	if got := integrationStatuses(reqs); !reflect.DeepEqual(got, []int{200, 200, 304, 304}) {
		t.Fatalf("InProgressJobs statuses = %v, want [200 200 304 304]", got)
	}
	if got := integrationConditionals(reqs); !reflect.DeepEqual(got, []string{"", "", `"queued-e"`, `"in_progress-e"`}) {
		t.Fatalf("InProgressJobs If-None-Match = %v, want empty then queued-e and in_progress-e", got)
	}
	head, err := viewA.BranchHead(ctx, "main")
	if err != nil || head != "head-sha" {
		t.Fatalf("view A BranchHead() = (%q, %v), want (head-sha, nil)", head, err)
	}
	if srv.count() != 5 {
		t.Fatalf("requests after first judgment read = %d, want 5", srv.count())
	}
	_, err = viewA.BranchHead(ctx, "main")
	if kind, ok := KindOf(err); !ok || kind != RateLimited {
		t.Fatalf("second judgment read error = %v, want rate-limited", err)
	}
	if srv.count() != 5 {
		t.Fatalf("tick budget rejection sent HTTP request: requests = %d, want 5", srv.count())
	}
}

// TestIntegrationTickBudgetExhaustion checks exhausted per-tick budgets reject optional reads while emergency writes proceed.
func TestIntegrationTickBudgetExhaustion(t *testing.T) {
	const (
		headPath      = "/repos/owner/repo/git/ref/heads/main"
		updateRefPath = "/repos/owner/repo/git/refs/heads/main"
	)
	ctx := context.Background()
	clock := newIntegrationClock()
	after := newIntegrationAfter(clock, false)
	srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == headPath && r.Method == http.MethodGet:
			integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"abc"}}`)
		case r.URL.Path == updateRefPath && r.Method == http.MethodPatch:
			integrationWriteJSON(w, http.StatusOK, `{"ref":"refs/heads/main","object":{"sha":"target"}}`)
		default:
			integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected request"}`)
		}
	})
	f := newIntegrationFactory(t, srv, clock, after, nil)
	view := f.View("main")
	for i := 0; i < 64; i++ {
		sha, err := view.BranchHead(ctx, "main")
		if err != nil || sha != "abc" {
			t.Fatalf("BranchHead() call %d = (%q, %v), want (abc, nil)", i+1, sha, err)
		}
	}
	if srv.count() != 64 {
		t.Fatalf("requests after 64 reads = %d, want 64", srv.count())
	}
	_, err := view.BranchHead(ctx, "main")
	if kind, ok := KindOf(err); !ok || kind != RateLimited {
		t.Fatalf("read after 64-request tick error = %v, want rate-limited", err)
	}
	if srv.count() != 64 {
		t.Fatalf("tick budget rejection sent HTTP request: requests = %d, want 64", srv.count())
	}
	if err := view.UpdateRef(ctx, "main", "target"); err != nil {
		t.Fatalf("UpdateRef() after tick exhaustion error = %v, want nil", err)
	}
	if srv.count() != 65 {
		t.Fatalf("requests after emergency write = %d, want 65", srv.count())
	}
	updateReqs := srv.snapshotPath(updateRefPath)
	if len(updateReqs) != 1 || updateReqs[0].method != http.MethodPatch || updateReqs[0].status != http.StatusOK {
		t.Fatalf("emergency write requests = %+v, want one successful PATCH", updateReqs)
	}
}

// TestIntegrationTokenRotationCacheScopeLRU checks token rotation changes the cache scope and evicts old entries by LRU.
func TestIntegrationTokenRotationCacheScopeLRU(t *testing.T) {
	const (
		tokenOne = "ghp_alpha_secret_token_001"
		tokenTwo = "ghp_beta_secret_token_002"
	)
	ctx := context.Background()
	clock := newIntegrationClock()
	after := newIntegrationAfter(clock, false)
	src := &integrationTokenSource{token: tokenOne}
	srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
		auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		branch := strings.TrimPrefix(r.URL.Path, "/repos/owner/repo/git/ref/heads/")
		prefix := ""
		switch auth {
		case tokenOne:
			prefix = "one"
		case tokenTwo:
			prefix = "two"
		}
		etag := `"` + prefix + "-" + branch + `"`
		w.Header().Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"sha-`+branch+`"}}`)
	})
	f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
		cfg.Token = ""
		cfg.TokenSource = src
		cfg.ETagCapacity = 3
	})
	view := f.View("main")
	call := func(branch string) {
		t.Helper()
		sha, err := view.BranchHead(ctx, branch)
		if err != nil || sha != "sha-"+branch {
			t.Fatalf("BranchHead(%q) = (%q, %v), want (sha-%s, nil)", branch, sha, err, branch)
		}
	}
	call("a")
	clock.Advance(time.Second)
	call("b")
	clock.Advance(time.Second)
	call("c")
	clock.Advance(time.Second)
	call("a")
	src.SetToken(tokenTwo)
	clock.Advance(time.Second)
	call("a")
	src.SetToken(tokenOne)
	clock.Advance(time.Second)
	call("a")
	clock.Advance(time.Second)
	call("b")

	reqs := srv.snapshot()
	if len(reqs) != 7 {
		t.Fatalf("requests = %d, want 7", len(reqs))
	}
	if got := integrationStatuses(reqs); !reflect.DeepEqual(got, []int{200, 200, 200, 304, 200, 304, 200}) {
		t.Fatalf("statuses = %v, want [200 200 200 304 200 304 200]", got)
	}
	if got := integrationConditionals(reqs); !reflect.DeepEqual(got, []string{
		"", "", "", `"one-a"`, "", `"one-a"`, "",
	}) {
		t.Fatalf("If-None-Match = %v, want [\"\" \"\" \"\" one-a \"\" one-a \"\"]", got)
	}
	for i, req := range reqs {
		wantToken := tokenOne
		if i == 4 {
			wantToken = tokenTwo
		}
		if got := req.header.Get("Authorization"); got != "Bearer "+wantToken {
			t.Fatalf("request %d Authorization = %q, want bearer token %d", i, got, i)
		}
		for name, values := range req.header {
			if strings.EqualFold(name, "Authorization") {
				continue
			}
			if strings.Contains(name, tokenOne) || strings.Contains(name, tokenTwo) {
				t.Fatalf("request %d header name %q contains raw token", i, name)
			}
			for _, value := range values {
				if strings.Contains(value, tokenOne) || strings.Contains(value, tokenTwo) {
					t.Fatalf("request %d header %s = %q contains raw token", i, name, value)
				}
			}
		}
		if strings.Contains(req.path, tokenOne) || strings.Contains(req.path, tokenTwo) ||
			strings.Contains(req.query, tokenOne) || strings.Contains(req.query, tokenTwo) {
			t.Fatalf("request %d URL path/query contains raw token: %s?%s", i, req.path, req.query)
		}
	}

	keys := integrationCacheKeys(f)
	if len(keys) == 0 {
		t.Fatal("cache is empty after cached requests")
	}
	digestOne := integrationTokenDigest(tokenOne)
	digestTwo := integrationTokenDigest(tokenTwo)
	hasOne, hasTwo := false, false
	for _, key := range keys {
		if strings.Contains(key, tokenOne) || strings.Contains(key, tokenTwo) {
			t.Fatalf("cache key %q contains raw token", key)
		}
		if strings.Contains(key, digestOne) {
			hasOne = true
		}
		if strings.Contains(key, digestTwo) {
			hasTwo = true
		}
	}
	if !hasOne || !hasTwo {
		t.Fatalf("cache keys %v do not scope both token digests", keys)
	}
}

// TestIntegrationTokenRedaction checks tokens stay out of request-derived errors, cache keys, and metrics.
func TestIntegrationTokenRedaction(t *testing.T) {
	ctx := context.Background()

	t.Run("classified error and request headers hide token", func(t *testing.T) {
		const rawToken = "ghp_redaction_secret_999"
		clock := newIntegrationClock()
		after := newIntegrationAfter(clock, false)
		srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
			integrationWriteJSON(w, http.StatusUnauthorized, `{"message":"bad credentials `+rawToken+`"}`)
		})
		f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
			cfg.Token = rawToken
		})
		_, err := f.View("main").BranchHead(ctx, "main")
		if kind, ok := KindOf(err); !ok || kind != Auth {
			t.Fatalf("BranchHead() error = %v, want auth", err)
		}
		if strings.Contains(err.Error(), rawToken) {
			t.Fatalf("error %q contains raw token", err.Error())
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || strings.Contains(apiErr.Message, rawToken) {
			t.Fatalf("error message %q contains raw token", apiErr.Message)
		}
		reqs := srv.snapshot()
		if len(reqs) != 1 {
			t.Fatalf("requests = %d, want 1", len(reqs))
		}
		if got := reqs[0].header.Get("Authorization"); got != "Bearer "+rawToken {
			t.Fatalf("Authorization = %q, want bearer token", got)
		}
		for name, values := range reqs[0].header {
			if strings.EqualFold(name, "Authorization") {
				continue
			}
			for _, value := range values {
				if strings.Contains(value, rawToken) {
					t.Fatalf("request header %s = %q contains raw token", name, value)
				}
			}
		}
		if keys := integrationCacheKeys(f); len(keys) != 0 {
			t.Fatalf("cache keys after 401 = %v, want none", keys)
		}
	})

	t.Run("token source error hides underlying message", func(t *testing.T) {
		const rawToken = "ghp_source_secret_888"
		clock := newIntegrationClock()
		after := newIntegrationAfter(clock, false)
		srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
			integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"unused"}}`)
		})
		src := &integrationTokenSource{token: rawToken, err: errors.New("refresh failed for " + rawToken)}
		f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
			cfg.Token = ""
			cfg.TokenSource = src
		})
		_, err := f.View("main").BranchHead(ctx, "main")
		if kind, ok := KindOf(err); !ok || kind != Auth {
			t.Fatalf("BranchHead() error = %v, want auth", err)
		}
		if strings.Contains(err.Error(), rawToken) {
			t.Fatalf("error %q contains raw token", err.Error())
		}
		if srv.count() != 0 {
			t.Fatalf("requests after token source error = %d, want 0", srv.count())
		}
		if src.Calls() != 1 {
			t.Fatalf("token source calls = %d, want 1", src.Calls())
		}
	})
}

// TestIntegrationConcurrentViews checks concurrent calls across views produce consistent results and request counts.
func TestIntegrationConcurrentViews(t *testing.T) {
	const (
		protectionPath = "/repos/owner/repo/branches/main/protection"
		rulesetPath    = "/repos/owner/repo/rules/branches/main"
		checkRunsPath  = "/repos/owner/repo/commits/sha-1/check-runs"
		runnersPath    = "/repos/owner/repo/actions/runners"
		headPath       = "/repos/owner/repo/git/ref/heads/main"
		updateRefPath  = "/repos/owner/repo/git/refs/heads/main"
		workersPerKind = 2
		iterations     = 2
		kinds          = 5
		workerCount    = kinds * workersPerKind
	)
	clock := newIntegrationClock()
	after := newIntegrationAfter(clock, false)
	rec := &integrationRecorder{}
	srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
		writeConditional := func(etag, body string) {
			w.Header().Set("ETag", etag)
			if r.Header.Get("If-None-Match") == etag {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			integrationWriteJSON(w, http.StatusOK, body)
		}
		switch r.URL.Path {
		case protectionPath:
			writeConditional(`"prot-e"`, `{"required_status_checks":{"checks":[{"context":"unit","app_id":0}]}}`)
		case rulesetPath:
			writeConditional(`"rule-e"`, `[]`)
		case checkRunsPath:
			writeConditional(`"checks-e"`, `{"total_count":1,"check_runs":[{"id":1,"name":"unit","status":"completed","conclusion":"success","head_sha":"sha-1","app":{"id":7},"check_suite":{"id":55}}]}`)
		case runnersPath:
			writeConditional(`"runners-e"`, `{"total_count":1,"runners":[{"id":1,"name":"linux-1","status":"online","busy":true,"labels":[{"name":"linux"}]}]}`)
		case headPath:
			writeConditional(`"head-e"`, `{"object":{"sha":"sha-1"}}`)
		case updateRefPath:
			if r.Method != http.MethodPatch {
				integrationWriteJSON(w, http.StatusMethodNotAllowed, `{"message":"unexpected method"}`)
				return
			}
			integrationWriteJSON(w, http.StatusOK, `{"ref":"refs/heads/main","object":{"sha":"sha-1"}}`)
		default:
			integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected path"}`)
		}
	})
	f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
		cfg.Recorder = rec
	})
	type workerOutcome struct {
		err      error
		required RequiredChecks
		checks   []CheckRun
		runners  RunnerStatus
		head     string
	}
	outcomes := make([]workerOutcome, workerCount)
	start := make(chan struct{})
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for w := 0; w < workerCount; w++ {
		kind := w / workersPerKind
		view := f.View(fmt.Sprintf("target-%d", w))
		wg.Add(1)
		go func(w, kind int, view Client) {
			defer wg.Done()
			<-start
			var out workerOutcome
			for iter := 0; iter < iterations; iter++ {
				switch kind {
				case 0:
					out.required, out.err = view.RequiredChecks(ctx, "main")
				case 1:
					out.checks, out.err = view.CheckRuns(ctx, "sha-1", CheckFilter{Checks: []RequiredCheck{{Context: "unit"}}})
				case 2:
					out.runners, out.err = view.Runners(ctx, nil)
				case 3:
					out.head, out.err = view.BranchHead(ctx, "main")
				case 4:
					out.err = view.UpdateRef(ctx, "main", "sha-1")
				}
				if out.err != nil {
					break
				}
			}
			outcomes[w] = out
		}(w, kind, view)
	}
	close(start)
	wg.Wait()

	wantRequired := RequiredChecks{
		Checks:  []RequiredCheck{{Context: "unit"}},
		Sources: []string{"branch_protection"},
	}
	wantRunners := RunnerStatus{Total: 1, ByLabel: map[string]LabelCount{"linux": {Online: 1, Busy: 1}}}
	for w, out := range outcomes {
		if out.err != nil {
			t.Fatalf("worker %d error = %v, want nil", w, out.err)
		}
		switch w / workersPerKind {
		case 0:
			if !reflect.DeepEqual(out.required, wantRequired) {
				t.Errorf("worker %d RequiredChecks() = %#v, want %#v", w, out.required, wantRequired)
			}
		case 1:
			if len(out.checks) != 1 || out.checks[0].Name != "unit" || out.checks[0].Status != "completed" || out.checks[0].Conclusion != "success" {
				t.Errorf("worker %d CheckRuns() = %#v, want one completed unit check", w, out.checks)
			}
		case 2:
			if !reflect.DeepEqual(out.runners, wantRunners) {
				t.Errorf("worker %d Runners() = %#v, want %#v", w, out.runners, wantRunners)
			}
		case 3:
			if out.head != "sha-1" {
				t.Errorf("worker %d BranchHead() = %q, want sha-1", w, out.head)
			}
		}
	}

	pathCounts := map[string]int{
		protectionPath: workersPerKind * iterations,
		rulesetPath:    workersPerKind * iterations,
		checkRunsPath:  workersPerKind * iterations,
		runnersPath:    workersPerKind * iterations,
		headPath:       workersPerKind * iterations,
		updateRefPath:  workersPerKind * iterations,
	}
	wantRequests := 0
	for _, count := range pathCounts {
		wantRequests += count
	}
	if got := srv.count(); got != wantRequests {
		t.Fatalf("requests = %d, want %d", got, wantRequests)
	}
	for path, want := range pathCounts {
		if got := len(srv.snapshotPath(path)); got != want {
			t.Errorf("path %s requests = %d, want %d", path, got, want)
		}
	}

	samples := rec.snapshot()
	if len(samples) != wantRequests {
		t.Fatalf("metric samples = %d, want %d", len(samples), wantRequests)
	}
	methodCounts := make(map[string]int)
	for i, sample := range samples {
		if sample.name != githubRequestDurationMetric {
			t.Fatalf("sample %d metric name = %q, want %q", i, sample.name, githubRequestDurationMetric)
		}
		if len(sample.labels) != 2 || sample.labels["outcome"] != "ok" {
			t.Fatalf("sample %d labels = %v, want method and ok outcome", i, sample.labels)
		}
		if math.IsNaN(sample.seconds) || math.IsInf(sample.seconds, 0) || sample.seconds < 0 {
			t.Fatalf("sample %d duration = %v, want finite non-negative", i, sample.seconds)
		}
		methodCounts[sample.labels["method"]]++
	}
	wantMethodCounts := map[string]int{
		"RequiredChecks": workersPerKind * iterations * 2,
		"CheckRuns":      workersPerKind * iterations,
		"Runners":        workersPerKind * iterations,
		"BranchHead":     workersPerKind * iterations,
		"UpdateRef":      workersPerKind * iterations,
	}
	if !reflect.DeepEqual(methodCounts, wantMethodCounts) {
		t.Fatalf("metric method counts = %v, want %v", methodCounts, wantMethodCounts)
	}
}

// TestIntegrationMetricsPaginationRetriesAndGateWait checks metrics count pages and retries but exclude gate waits.
func TestIntegrationMetricsPaginationRetriesAndGateWait(t *testing.T) {
	ctx := context.Background()

	t.Run("pagination records every page", func(t *testing.T) {
		const runsPath = "/repos/owner/repo/actions/runs"
		clock := newIntegrationClock()
		after := newIntegrationAfter(clock, false)
		rec := &integrationRecorder{}
		srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != runsPath {
				integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected path"}`)
				return
			}
			if r.URL.Query().Get("page") == "2" {
				clock.Advance(150 * time.Millisecond)
				integrationWriteJSON(w, http.StatusOK, `{"total_count":2,"workflow_runs":[{"id":2,"name":"CI 2","event":"push","status":"completed","conclusion":"failure","head_sha":"abc","check_suite_id":12,"run_attempt":2,"run_started_at":"2026-01-01T00:02:00Z","updated_at":"2026-01-01T00:03:00Z","html_url":"https://example.invalid/runs/2","pull_requests":[]}]}`)
				return
			}
			clock.Advance(100 * time.Millisecond)
			w.Header().Set("Link", `</repos/owner/repo/actions/runs?head_sha=abc&page=2>; rel="next"`)
			integrationWriteJSON(w, http.StatusOK, `{"total_count":2,"workflow_runs":[{"id":1,"name":"CI 1","event":"push","status":"completed","conclusion":"success","head_sha":"abc","check_suite_id":11,"run_attempt":1,"run_started_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:01:00Z","html_url":"https://example.invalid/runs/1","pull_requests":[{"number":7}]}]}`)
		})
		f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
			cfg.Recorder = rec
		})
		runs, err := f.View("main").WorkflowRuns(ctx, "abc", RunFilter{})
		if err != nil {
			t.Fatalf("WorkflowRuns() error = %v, want nil", err)
		}
		if len(runs) != 2 || runs[0].ID != 1 || runs[1].ID != 2 || runs[0].CheckSuiteID != 11 || runs[1].CheckSuiteID != 12 {
			t.Fatalf("WorkflowRuns() = %#v, want runs 1 and 2", runs)
		}
		if len(runs[0].PullRequests) != 1 || runs[0].PullRequests[0] != 7 {
			t.Fatalf("WorkflowRuns()[0].PullRequests = %v, want [7]", runs[0].PullRequests)
		}
		if srv.count() != 2 {
			t.Fatalf("requests = %d, want 2", srv.count())
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("metric samples = %d, want 2", len(samples))
		}
		integrationAssertSample(t, samples[0], "WorkflowRuns", "ok", 0.1)
		integrationAssertSample(t, samples[1], "WorkflowRuns", "ok", 0.15)
	})

	t.Run("retries record every attempt without backoff wait", func(t *testing.T) {
		const headPath = "/repos/owner/repo/git/ref/heads/main"
		clock := newIntegrationClock()
		after := newIntegrationAfter(clock, true)
		rec := &integrationRecorder{}
		var attempts atomic.Int32
		srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != headPath {
				integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected path"}`)
				return
			}
			if attempts.Add(1) == 1 {
				clock.Advance(100 * time.Millisecond)
				integrationWriteJSON(w, http.StatusInternalServerError, `{"message":"temporary failure"}`)
				return
			}
			clock.Advance(200 * time.Millisecond)
			integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"retried"}}`)
		})
		f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
			cfg.Recorder = rec
		})
		sha, err := f.View("main").BranchHead(ctx, "main")
		if err != nil || sha != "retried" {
			t.Fatalf("BranchHead() = (%q, %v), want (retried, nil)", sha, err)
		}
		if srv.count() != 2 {
			t.Fatalf("requests = %d, want 2", srv.count())
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("metric samples = %d, want 2", len(samples))
		}
		integrationAssertSample(t, samples[0], "BranchHead", "error", 0.1)
		integrationAssertSample(t, samples[1], "BranchHead", "ok", 0.2)
	})

	t.Run("gate wait is excluded from request duration", func(t *testing.T) {
		const headPath = "/repos/owner/repo/git/ref/heads/main"
		clock := newIntegrationClock()
		after := newIntegrationAfter(clock, true)
		rec := &integrationRecorder{}
		var attempts atomic.Int32
		srv := newIntegrationServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != headPath {
				integrationWriteJSON(w, http.StatusNotFound, `{"message":"unexpected path"}`)
				return
			}
			n := attempts.Add(1)
			clock.Advance(100 * time.Millisecond)
			if n == 1 {
				w.Header().Set("Retry-After", "30")
				integrationWriteJSON(w, http.StatusTooManyRequests, `{"message":"secondary rate limit"}`)
				return
			}
			integrationWriteJSON(w, http.StatusOK, `{"object":{"sha":"after-gate"}}`)
		})
		f := newIntegrationFactory(t, srv, clock, after, func(cfg *Config) {
			cfg.Recorder = rec
		})
		view := f.View("main")
		_, err := view.BranchHead(ctx, "main")
		if kind, ok := KindOf(err); !ok || kind != RateLimited {
			t.Fatalf("first BranchHead() error = %v, want rate-limited", err)
		}
		sha, err := view.BranchHead(ctx, "main")
		if err != nil || sha != "after-gate" {
			t.Fatalf("second BranchHead() = (%q, %v), want (after-gate, nil)", sha, err)
		}
		if srv.count() != 2 {
			t.Fatalf("requests = %d, want 2", srv.count())
		}
		foundWait := false
		for _, wait := range after.recorded() {
			if wait == 30*time.Second {
				foundWait = true
			}
		}
		if !foundWait {
			t.Fatalf("gate waits = %v, want 30s", after.recorded())
		}
		samples := rec.snapshot()
		if len(samples) != 2 {
			t.Fatalf("metric samples = %d, want 2", len(samples))
		}
		integrationAssertSample(t, samples[0], "BranchHead", "error", 0.1)
		integrationAssertSample(t, samples[1], "BranchHead", "ok", 0.1)
	})
}
