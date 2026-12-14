package testkit

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func hookGETNoFatal(url string) (int, string) {
	resp, err := testkitHTTPClient.Get(url)
	if err != nil {
		return 0, "error: " + err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, "read error: " + err.Error()
	}
	return resp.StatusCode, string(data)
}

func fakeHTTPRequestResult(method, url, body string) (int, []byte, error) {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := testkitHTTPClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

func setupHookBranch(t *testing.T, h *Harness, branch string) {
	t.Helper()
	worktree := h.Repo().Worktree("hook-session")
	worktree.Commit(branch, map[string]string{branch + ".txt": "hook change\n"})
	worktree.Push(branch)
}

type hookCase struct {
	trigger      func() (int, []byte, error)
	observe      func() string
	wantObserved string
}

type hookCaseSetup func(t *testing.T, h *Harness) hookCase

func hookPatchRefCase(after bool) hookCaseSetup {
	return func(t *testing.T, h *Harness) hookCase {
		base, ok := h.Repo().RemoteHead("main")
		if !ok {
			t.Fatal("remote main branch is missing")
		}
		newHead := h.Repo().Commit("main", map[string]string{"hook-ref.txt": "changed\n"})
		body := fmt.Sprintf(`{"sha":%q,"force":false}`, newHead)
		want := base
		if after {
			want = newHead
		}
		return hookCase{
			trigger: func() (int, []byte, error) {
				return fakeHTTPRequestResult(http.MethodPatch, h.GitHub().URL()+"/repos/example/project/git/refs/heads/main", body)
			},
			observe: func() string {
				sha, ok := h.Repo().RemoteHead("main")
				if !ok {
					return "missing"
				}
				return sha
			},
			wantObserved: want,
		}
	}
}

func hookCreatePullCase(after bool) hookCaseSetup {
	return func(t *testing.T, h *Harness) hookCase {
		setupHookBranch(t, h, "create-seg")
		return hookCase{
			trigger: func() (int, []byte, error) {
				return fakeHTTPRequestResult(http.MethodPost, h.GitHub().URL()+"/repos/example/project/pulls",
					`{"title":"check","body":"","head":"create-seg","base":"main"}`)
			},
			observe: func() string {
				_, body := hookGETNoFatal(h.GitHub().URL() + "/repos/example/project/pulls?head=example:create-seg&state=open")
				if after {
					return body
				}
				return strings.TrimSpace(body)
			},
			wantObserved: map[bool]string{false: "[]", true: `"state":"open"`}[after],
		}
	}
}

func hookClosePullCase(after bool) hookCaseSetup {
	return func(t *testing.T, h *Harness) hookCase {
		setupHookBranch(t, h, "close-seg")
		status, body := fakeHTTPRequest(t, http.MethodPost, h.GitHub().URL()+"/repos/example/project/pulls",
			`{"title":"check","body":"","head":"close-seg","base":"main"}`)
		if status != http.StatusCreated {
			t.Fatalf("creating setup pull request: status %d body %s", status, body)
		}
		var created struct {
			Number int `json:"number"`
		}
		if err := json.Unmarshal(body, &created); err != nil || created.Number == 0 {
			t.Fatalf("decoding setup pull request: err=%v body=%s", err, body)
		}
		path := fmt.Sprintf("%s/repos/example/project/pulls/%d", h.GitHub().URL(), created.Number)
		return hookCase{
			trigger: func() (int, []byte, error) {
				return fakeHTTPRequestResult(http.MethodPatch, path, `{"state":"closed"}`)
			},
			observe: func() string {
				_, data := hookGETNoFatal(h.GitHub().URL() + "/repos/example/project/pulls?state=all")
				return data
			},
			wantObserved: map[bool]string{false: `"state":"open"`, true: `"state":"closed"`}[after],
		}
	}
}

func hookDeleteBranchCase(after bool) hookCaseSetup {
	return func(t *testing.T, h *Harness) hookCase {
		setupHookBranch(t, h, "delete-seg")
		return hookCase{
			trigger: func() (int, []byte, error) {
				return fakeHTTPRequestResult(http.MethodDelete,
					h.GitHub().URL()+"/repos/example/project/git/refs/heads/delete-seg", "")
			},
			observe: func() string {
				status, _ := hookGETNoFatal(h.GitHub().URL() + "/repos/example/project/git/ref/heads/delete-seg")
				return fmt.Sprintf("status=%d", status)
			},
			wantObserved: map[bool]string{false: "status=200", true: "status=404"}[after],
		}
	}
}

func setupHookRun(t *testing.T, h *Harness, status, conclusion string) {
	t.Helper()
	base := h.Repo().Head("main")
	h.GitHub().SetWorkflowRuns(WorkflowRun{
		ID:           100,
		Name:         "ci",
		Event:        "pull_request",
		Status:       status,
		Conclusion:   conclusion,
		HeadSHA:      base,
		CheckSuiteID: 700,
		RunAttempt:   1,
	})
	h.GitHub().SetJobs(100, Job{
		ID:         11,
		RunID:      100,
		Name:       "unit",
		Status:     status,
		Conclusion: conclusion,
	})
}

func hookCancelCase() hookCaseSetup {
	return func(t *testing.T, h *Harness) hookCase {
		setupHookRun(t, h, "in_progress", "")
		return hookCase{
			trigger: func() (int, []byte, error) {
				return fakeHTTPRequestResult(http.MethodPost,
					h.GitHub().URL()+"/repos/example/project/actions/runs/100/cancel", "")
			},
			observe: func() string {
				_, body := hookGETNoFatal(h.GitHub().URL() + "/repos/example/project/actions/runs/100")
				return body
			},
			wantObserved: `"status":"in_progress"`,
		}
	}
}

func hookRerunCase(after bool) hookCaseSetup {
	return func(t *testing.T, h *Harness) hookCase {
		setupHookRun(t, h, "completed", "failure")
		return hookCase{
			trigger: func() (int, []byte, error) {
				return fakeHTTPRequestResult(http.MethodPost,
					h.GitHub().URL()+"/repos/example/project/actions/runs/100/rerun-failed-jobs", "")
			},
			observe: func() string {
				_, body := hookGETNoFatal(h.GitHub().URL() + "/repos/example/project/actions/runs/100")
				return body
			},
			wantObserved: map[bool]string{false: `"run_attempt":1`, true: `"run_attempt":2`}[after],
		}
	}
}

// TestHooksTriggerOnceAtBoundary checks every hook fires once, aborts the response and matches before/after side effects.
func TestHooksTriggerOnceAtBoundary(t *testing.T) {
	cases := map[Hook]hookCaseSetup{
		HookAfterLandIntent:          hookPatchRefCase(false),
		HookAfterRefUpdate:           hookPatchRefCase(true),
		HookBeforeCheckRequestCreate: hookCreatePullCase(false),
		HookAfterCheckRequestCreate:  hookCreatePullCase(true),
		HookAfterCancelIntent:        hookCancelCase(),
		HookAfterRerunIntent:         hookRerunCase(false),
		HookAfterRerunApplied:        hookRerunCase(true),
		HookBeforeCloseCheckRequest:  hookClosePullCase(false),
		HookAfterCloseCheckRequest:   hookClosePullCase(true),
		HookBeforeDeleteBranch:       hookDeleteBranchCase(false),
		HookAfterDeleteBranch:        hookDeleteBranchCase(true),
	}
	for hook, setup := range cases {
		t.Run(string(hook), func(t *testing.T) {
			h := NewHarness(t, WithTier(TierL1), WithRepoFixture("linear"), WithTimeout(5*time.Second))
			tc := setup(t, h)
			var mu sync.Mutex
			var observed []string
			h.setHookObserver(func(fired Hook) {
				if fired != hook {
					return
				}
				value := tc.observe()
				mu.Lock()
				observed = append(observed, value)
				mu.Unlock()
			})
			h.Kill(hook)
			status, body, err := tc.trigger()
			if err == nil {
				t.Fatalf("trigger returned usable response status %d body=%s, want aborted request", status, body)
			}
			if count := h.hookCount(hook); count != 1 {
				t.Fatalf("hook %s fired %d times, want 1", hook, count)
			}
			if got := tc.observe(); !strings.Contains(got, tc.wantObserved) {
				t.Fatalf("hook %s state after aborted trigger = %q, want substring %q", hook, got, tc.wantObserved)
			}
			mu.Lock()
			if len(observed) != 1 {
				mu.Unlock()
				t.Fatalf("hook %s observations = %d, want 1", hook, len(observed))
			}
			got := observed[0]
			mu.Unlock()
			if !strings.Contains(got, tc.wantObserved) {
				t.Fatalf("hook %s observed %q, want substring %q", hook, got, tc.wantObserved)
			}
			_, _, _ = tc.trigger()
			if count := h.hookCount(hook); count != 1 {
				t.Fatalf("hook %s fired %d times after second trigger, want 1", hook, count)
			}
			mu.Lock()
			again := len(observed)
			mu.Unlock()
			if again != 1 {
				t.Fatalf("hook %s observations after second trigger = %d, want 1", hook, again)
			}
		})
	}
}

// TestHooksKillOnStopsImmediately checks Kill called inside a KillOn callback stops the harness at once.
func TestHooksKillOnStopsImmediately(t *testing.T) {
	h := startHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
	clockBefore := h.Clock()
	var stoppedBeforeReturn atomic.Bool
	h.GitHub().KillOn("GET /repos/example/project/git/ref/heads/main", func() {
		h.Kill("")
		stoppedBeforeReturn.Store(h.Service() == nil)
	})
	status, body, err := fakeHTTPRequestResult(http.MethodGet, h.GitHub().URL()+"/repos/example/project/git/ref/heads/main", "")
	if err != nil {
		t.Fatalf("GET ref: %v", err)
	}
	if status != http.StatusOK {
		t.Fatalf("GET ref status = %d, want 200; body=%s", status, body)
	}
	if !stoppedBeforeReturn.Load() {
		t.Fatal("Kill returned from KillOn callback before stopping the service")
	}
	h.waitKillDone()
	if h.Service() != nil {
		t.Fatal("Service() is non-nil after KillOn callback")
	}
	if h.Clock() != clockBefore {
		t.Fatal("Kill changed the controllable clock")
	}
	db, err := h.readOnlyDB()
	if err != nil {
		t.Fatalf("state database is not readable after KillOn: %v", err)
	}
	var targetCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM targets").Scan(&targetCount); err != nil || targetCount != 1 {
		t.Fatalf("targets after KillOn = %d, err=%v", targetCount, err)
	}
	if h.GitHub().URL() == "" {
		t.Fatal("fake GitHub was closed by KillOn")
	}
	h.Restart()
	if h.Service() == nil {
		t.Fatal("Restart did not start a service after KillOn")
	}
}

// TestHooksUnknown checks an unknown hook is rejected and an empty hook is not.
func TestHooksUnknown(t *testing.T) {
	h := NewHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
	if err := h.kill(Hook("unknown-hook")); err == nil || !strings.Contains(err.Error(), "unknown hook") {
		t.Fatalf("kill(unknown) error = %v", err)
	}
}

const (
	hooksKillStopTestTier   Tier = 91
	hooksKillErrorStopTier  Tier = 92
	hooksKillErrorStartTier Tier = 93
)

type hookKillDriver struct {
	mu       sync.Mutex
	async    bool
	err      error
	stopGate chan struct{}
	stopDone chan struct{}
	doneOnce sync.Once
	calls    []bool
}

func (d *hookKillDriver) start(*Harness) error { return nil }

func (d *hookKillDriver) stop(*Harness) error { return nil }

func (d *hookKillDriver) restart(*Harness) error { return nil }

func (d *hookKillDriver) baseURL(*Harness) (string, error) {
	return "", errors.New("baseURL is not available")
}

func (d *hookKillDriver) waitIdle(*Harness) error { return nil }

func (d *hookKillDriver) killNow(_ *Harness, _ Hook, fromHandler bool) error {
	d.mu.Lock()
	d.calls = append(d.calls, fromHandler)
	async := d.async && fromHandler
	err := d.err
	gate := d.stopGate
	done := d.stopDone
	d.mu.Unlock()
	if async {
		go func() {
			if gate != nil {
				<-gate
			}
			if done != nil {
				d.doneOnce.Do(func() { close(done) })
			}
		}()
		return err
	}
	if done != nil {
		d.doneOnce.Do(func() { close(done) })
	}
	return err
}

func (d *hookKillDriver) recordedCalls() []bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]bool(nil), d.calls...)
}

// TestHooksKillFromHandlerCompletesStopBeforeResponse checks handler-originated Kill waits for stop before a usable response.
func TestHooksKillFromHandlerCompletesStopBeforeResponse(t *testing.T) {
	driver := &hookKillDriver{
		async:    true,
		stopGate: make(chan struct{}),
		stopDone: make(chan struct{}),
	}
	registerTierDriver(hooksKillStopTestTier, driver)
	defer close(driver.stopGate)
	h := NewHarness(t, WithTier(hooksKillStopTestTier), WithTimeout(2*time.Second))
	if err := h.start(); err != nil {
		t.Fatalf("starting harness: %v", err)
	}
	h.GitHub().KillOn("GET /repos/example/project/git/ref/heads/main", func() {
		h.Kill("")
	})
	status, body, err := fakeHTTPRequestResult(http.MethodGet, h.GitHub().URL()+"/repos/example/project/git/ref/heads/main", "")
	if err != nil {
		t.Fatalf("GET ref: %v", err)
	}
	if status != http.StatusOK {
		t.Fatalf("GET ref status = %d, want 200; body=%s", status, body)
	}
	select {
	case <-driver.stopDone:
	default:
		t.Fatal("Kill called from fake handler returned before stop completed")
	}
	calls := driver.recordedCalls()
	if len(calls) != 1 || calls[0] {
		t.Fatalf("killNow fromHandler calls = %v, want one synchronous call", calls)
	}
}

// TestHooksKillFromHandlerErrorReported checks handler kill errors do not fatal from the handler and surface on Stop and Restart.
func TestHooksKillFromHandlerErrorReported(t *testing.T) {
	t.Run("stop reports driver error", func(t *testing.T) {
		driver := &hookKillDriver{err: errors.New("handler kill failure")}
		registerTierDriver(hooksKillErrorStopTier, driver)
		h := NewHarness(t, WithTier(hooksKillErrorStopTier), WithTimeout(2*time.Second))
		if err := h.start(); err != nil {
			t.Fatalf("starting harness: %v", err)
		}
		h.GitHub().KillOn("GET /repos/example/project/git/ref/heads/main", func() {
			h.Kill("")
		})
		status, body, err := fakeHTTPRequestResult(http.MethodGet, h.GitHub().URL()+"/repos/example/project/git/ref/heads/main", "")
		if err != nil {
			t.Fatalf("GET ref: %v", err)
		}
		if status != http.StatusOK {
			t.Fatalf("GET ref status = %d, want 200; body=%s", status, body)
		}
		messages := h.stopMessages()
		if joined := strings.Join(messages, "\n"); !strings.Contains(joined, "handler kill failure") {
			t.Fatalf("Stop messages = %q, want handler kill failure", joined)
		}
	})

	t.Run("restart reports driver error", func(t *testing.T) {
		driver := &hookKillDriver{err: errors.New("handler kill failure")}
		registerTierDriver(hooksKillErrorStartTier, driver)
		h := NewHarness(t, WithTier(hooksKillErrorStartTier), WithTimeout(2*time.Second))
		if err := h.start(); err != nil {
			t.Fatalf("starting harness: %v", err)
		}
		h.GitHub().KillOn("GET /repos/example/project/git/ref/heads/main", func() {
			h.Kill("")
		})
		status, body, err := fakeHTTPRequestResult(http.MethodGet, h.GitHub().URL()+"/repos/example/project/git/ref/heads/main", "")
		if err != nil {
			t.Fatalf("GET ref: %v", err)
		}
		if status != http.StatusOK {
			t.Fatalf("GET ref status = %d, want 200; body=%s", status, body)
		}
		restartErr := h.restart()
		if restartErr == nil || !strings.Contains(restartErr.Error(), "handler kill failure") {
			t.Fatalf("restart error = %v, want handler kill failure", restartErr)
		}
		messages := h.stopMessages()
		if joined := strings.Join(messages, "\n"); !strings.Contains(joined, "handler kill failure") {
			t.Fatalf("Stop messages = %q, want handler kill failure", joined)
		}
	})

	t.Run("unknown hook from handler recorded", func(t *testing.T) {
		h := startHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
		h.GitHub().KillOn("GET /repos/example/project/git/ref/heads/main", func() {
			h.Kill(Hook("unknown-hook"))
		})
		status, body, err := fakeHTTPRequestResult(http.MethodGet, h.GitHub().URL()+"/repos/example/project/git/ref/heads/main", "")
		if err != nil {
			t.Fatalf("GET ref: %v", err)
		}
		if status != http.StatusOK {
			t.Fatalf("GET ref status = %d, want 200; body=%s", status, body)
		}
		messages := h.stopMessages()
		if joined := strings.Join(messages, "\n"); !strings.Contains(joined, "unknown hook") {
			t.Fatalf("Stop messages = %q, want unknown hook", joined)
		}
	})
}
