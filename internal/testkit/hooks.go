package testkit

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"

	"github.com/wangzw/merge-train/internal/testkit/github"
)

// Hook names a fake GitHub request boundary used to stop the harness.
type Hook string

const (
	// HookAfterLandIntent fires before the ref update request is handled.
	HookAfterLandIntent Hook = "after_land_intent"
	// HookAfterRefUpdate fires after the ref update side effect, before response.
	HookAfterRefUpdate Hook = "after_ref_update"
	// HookBeforeCheckRequestCreate fires before a pull request is created.
	HookBeforeCheckRequestCreate Hook = "before_check_request_create"
	// HookAfterCheckRequestCreate fires after a pull request is created, before response.
	HookAfterCheckRequestCreate Hook = "after_check_request_create"
	// HookAfterCancelIntent fires before a run cancel request is handled.
	HookAfterCancelIntent Hook = "after_cancel_intent"
	// HookAfterRerunIntent fires before a rerun request is handled.
	HookAfterRerunIntent Hook = "after_rerun_intent"
	// HookAfterRerunApplied fires after a rerun attempt is applied, before response.
	HookAfterRerunApplied Hook = "after_rerun_applied"
	// HookBeforeCloseCheckRequest fires before a pull request is closed.
	HookBeforeCloseCheckRequest Hook = "before_close_check_request"
	// HookAfterCloseCheckRequest fires after a pull request is closed, before response.
	HookAfterCloseCheckRequest Hook = "after_close_check_request"
	// HookBeforeDeleteBranch fires before a branch deletion is handled.
	HookBeforeDeleteBranch Hook = "before_delete_branch"
	// HookAfterDeleteBranch fires after a branch deletion, before response.
	HookAfterDeleteBranch Hook = "after_delete_branch"
)

type hookSpec struct {
	endpoint string
	point    HookPoint
}

var hookSpecs = map[Hook]hookSpec{
	HookAfterLandIntent:          {"PATCH /repos/{owner}/{repo}/git/refs/heads/{branch}", github.HookBefore},
	HookAfterRefUpdate:           {"PATCH /repos/{owner}/{repo}/git/refs/heads/{branch}", github.HookAfter},
	HookBeforeCheckRequestCreate: {"POST /repos/{owner}/{repo}/pulls", github.HookBefore},
	HookAfterCheckRequestCreate:  {"POST /repos/{owner}/{repo}/pulls", github.HookAfter},
	HookAfterCancelIntent:        {"POST /repos/{owner}/{repo}/actions/runs/{run_id}/cancel", github.HookBefore},
	HookAfterRerunIntent:         {"POST /repos/{owner}/{repo}/actions/runs/{run_id}/rerun-failed-jobs", github.HookBefore},
	HookAfterRerunApplied:        {"POST /repos/{owner}/{repo}/actions/runs/{run_id}/rerun-failed-jobs", github.HookAfter},
	HookBeforeCloseCheckRequest:  {"PATCH /repos/{owner}/{repo}/pulls/{number}", github.HookBefore},
	HookAfterCloseCheckRequest:   {"PATCH /repos/{owner}/{repo}/pulls/{number}", github.HookAfter},
	HookBeforeDeleteBranch:       {"DELETE /repos/{owner}/{repo}/git/refs/heads/{branch}", github.HookBefore},
	HookAfterDeleteBranch:        {"DELETE /repos/{owner}/{repo}/git/refs/heads/{branch}", github.HookAfter},
}

func specForHook(at Hook) (hookSpec, error) {
	spec, ok := hookSpecs[at]
	if !ok {
		return hookSpec{}, fmt.Errorf("unknown hook %q", at)
	}
	return spec, nil
}

// Kill stops the harness immediately when called from a fake GitHub callback,
// or registers a one-shot stop at at when called from the test goroutine.
// An empty Hook stops the harness immediately.
func (h *Harness) Kill(at Hook) {
	if calledFromFakeHandler() {
		if err := h.kill(at); err != nil {
			h.recordKillError(err)
		}
		return
	}
	h.t.Helper()
	if err := h.kill(at); err != nil {
		h.t.Fatalf("testkit: killing harness: %v", err)
	}
}

func (h *Harness) kill(at Hook) error {
	driver, err := tierDriverFor(h.opt.tier)
	if err != nil {
		return err
	}
	if at != "" {
		if _, err := specForHook(at); err != nil {
			return err
		}
	}
	if calledFromFakeHandler() {
		if at != "" {
			h.noteHook(at)
		}
		if err := driver.killNow(h, at, false); err != nil {
			h.recordKillError(err)
			return err
		}
		return nil
	}
	if at == "" {
		return driver.killNow(h, "", false)
	}
	spec, _ := specForHook(at)
	if h.fake == nil {
		return fmt.Errorf("killing harness at %s: fake GitHub is not configured", at)
	}
	var once sync.Once
	h.fake.AbortAt(spec.endpoint, spec.point, func() bool {
		aborted := false
		once.Do(func() {
			aborted = true
			h.noteHook(at)
			if err := driver.killNow(h, at, false); err != nil {
				h.recordKillError(err)
			}
		})
		return aborted
	})
	return nil
}

func (h *Harness) recordKillError(err error) {
	if err == nil {
		return
	}
	h.mu.Lock()
	if h.killErr == nil {
		h.killErr = err
	} else if !errors.Is(h.killErr, err) {
		h.killErr = errors.Join(h.killErr, err)
	}
	h.mu.Unlock()
}

func (h *Harness) noteHook(at Hook) {
	h.hookMu.Lock()
	if h.hookFired == nil {
		h.hookFired = map[Hook]int{}
	}
	h.hookFired[at]++
	observer := h.onHook
	h.hookMu.Unlock()
	if observer != nil {
		observer(at)
	}
}

func (h *Harness) hookCount(at Hook) int {
	h.hookMu.Lock()
	defer h.hookMu.Unlock()
	return h.hookFired[at]
}

func (h *Harness) setHookObserver(observer func(Hook)) {
	h.hookMu.Lock()
	h.onHook = observer
	h.hookMu.Unlock()
}

func calledFromFakeHandler() bool {
	var pcs [32]uintptr
	n := runtime.Callers(2, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		name := frame.Function
		if strings.Contains(name, "testkit/github.") &&
			(strings.Contains(name, "serveHTTP") || strings.Contains(name, "runHooks")) {
			return true
		}
		if !more {
			break
		}
	}
	return false
}
