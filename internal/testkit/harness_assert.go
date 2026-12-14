package testkit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"
)

const harnessPollInterval = 5 * time.Millisecond

// Eventually polls cond until it returns true or timeout expires, adding harness
// diagnostics to the timeout failure message.
func (h *Harness) Eventually(timeout time.Duration, cond func() bool) {
	h.t.Helper()
	if timeout <= 0 {
		timeout = h.opt.timeout
	}
	ok, message := h.eventually(timeout, cond)
	if !ok {
		h.t.Fatalf("%s", message)
	}
}

func (h *Harness) eventually(timeout time.Duration, cond func() bool) (bool, string) {
	if cond() {
		return true, ""
	}
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false, fmt.Sprintf("condition not satisfied within %s\n%s", timeout, h.diagnostics())
		}
		step := harnessPollInterval
		if remaining < step {
			step = remaining
		}
		time.Sleep(step)
		if cond() {
			return true, ""
		}
	}
}

// RequireSegmentState fails t unless the segment reaches state want, polling
// the read-only state database until the timeout and stopping early on a
// mismatched terminal state.
func RequireSegmentState(t *testing.T, h *Harness, id int, want string) {
	t.Helper()
	if h == nil {
		t.Fatal("testkit: RequireSegmentState requires a harness")
	}
	var (
		state    string
		found    bool
		queryErr error
	)
	check := func() bool {
		state, found, queryErr = h.segmentState(id)
		if queryErr != nil || !found {
			return false
		}
		if state == want {
			return true
		}
		return state == "landed" || state == "voided"
	}
	ok, message := h.eventually(h.opt.timeout, check)
	if queryErr != nil {
		t.Fatalf("testkit: reading segment %d: %v", id, queryErr)
	}
	if !ok {
		t.Fatalf("%s", message)
	}
	if !found {
		t.Fatalf("segment %d not found\n%s", id, h.diagnostics())
	}
	if state != want {
		t.Fatalf("segment %d state = %q, want %q\n%s", id, state, want, h.diagnostics())
	}
}

func (h *Harness) segmentState(id int) (string, bool, error) {
	db, err := h.readOnlyDB()
	if err != nil {
		return "", false, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
	defer cancel()
	var state string
	err = db.QueryRowContext(ctx, "SELECT state FROM segments WHERE id = ?", id).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("querying segment %d: %w", id, err)
	}
	return state, true, nil
}
