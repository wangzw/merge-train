package train

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

func seedUnknownLandIntent(t *testing.T, env *landingTestEnv, seg segmentRow, unknownAt time.Time) int64 {
	t.Helper()
	rawIntent, err := json.Marshal(actionIntent{
		Kind:      actionKindLand,
		Target:    seg.Target,
		SegmentID: seg.ID,
		Branch:    seg.Branch,
		Base:      seg.Base,
		Head:      seg.Head,
		SHA:       seg.Head,
	})
	if err != nil {
		t.Fatalf("encoding intent: %v", err)
	}
	at := unknownAt.UTC()
	rawResult, err := json.Marshal(actionResult{UnknownAt: &at})
	if err != nil {
		t.Fatalf("encoding result: %v", err)
	}
	id, err := env.st.insertAction(env.db, actionRow{
		Repo:    env.repo,
		Target:  seg.Target,
		Kind:    actionKindLand,
		Intent:  string(rawIntent),
		Result:  string(rawResult),
		Status:  string(actionPending),
		Created: at,
	})
	if err != nil {
		t.Fatalf("seeding pending land action: %v", err)
	}
	return id
}

func pendingLandActions(t *testing.T, env *landingTestEnv) []actionRow {
	t.Helper()
	var out []actionRow
	for _, row := range landingActionsByKind(env.actionRows(t, "main"), actionKindLand) {
		if row.Status == string(actionPending) {
			out = append(out, row)
		}
	}
	return out
}

func landActions(t *testing.T, env *landingTestEnv) []actionRow {
	t.Helper()
	return landingActionsByKind(env.actionRows(t, "main"), actionKindLand)
}

func requireTickNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("TickNow: %v", err)
	}
}

func TestRecordPushResultUnknownThen403StaysPendingAndEndsAfterWait(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)

	var mu sync.Mutex
	attempts := 0
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()
		if branch != "main" {
			return nil
		}
		if n == 1 {
			return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
		}
		return &github.Error{Kind: github.Auth, Status: 403, Message: "Forbidden"}
	})

	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	pending := pendingLandActions(t, env)
	if len(pending) != 1 {
		t.Fatalf("land actions after unknown = %+v, want one pending", landActions(t, env))
	}
	res := landingActionResult(t, pending[0])
	if res.UnknownAt == nil || !res.UnknownAt.Equal(env.now) {
		t.Fatalf("pending result unknown_at = %v, want %v", res.UnknownAt, env.now)
	}
	if res.ErrorKind != "" {
		t.Errorf("pending result error_kind = %q, want empty", res.ErrorKind)
	}
	requireCancelRefusedUnknown(t, env, seg.ID)

	for round := 0; round < 2; round++ {
		env.clk.Advance(20 * time.Second)
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		pending = pendingLandActions(t, env)
		if len(pending) != 1 {
			t.Fatalf("land actions after 403 round %d = %+v, want same pending intent", round+1, landActions(t, env))
		}
		if pending[0].Finished != nil {
			t.Errorf("pending intent finished = %v, want nil", pending[0].Finished)
		}
		res = landingActionResult(t, pending[0])
		if res.ErrorKind != "" {
			t.Errorf("pending result after 403 round %d error_kind = %q, want empty", round+1, res.ErrorKind)
		}
		if res.UnknownAt == nil || !res.UnknownAt.Equal(env.now) {
			t.Errorf("pending result after 403 round %d unknown_at = %v, want original %v", round+1, res.UnknownAt, env.now)
		}
		requireCancelRefusedUnknown(t, env, seg.ID)
	}
	if got := landingBranchHead(t, env, "main"); got != "base-0" {
		t.Errorf("remote head = %q, want base-0", got)
	}
	if segRow := env.loadSegment(t, seg.ID); segRow.State != "passed" || segRow.Ended != nil {
		t.Errorf("segment = state %q ended %v, want passed", segRow.State, segRow.Ended)
	}

	env.clk.Advance(6 * time.Second)
	err := env.svc.TickNow(context.Background(), "main")
	if err == nil {
		t.Fatal("TickNow after wait = nil, want auth-error problem")
	}
	code, status, _ := problemCode(t, err)
	if code != "urn:merge-train:auth-error" || status != 502 {
		t.Fatalf("TickNow after wait error = %v, want auth-error problem", err)
	}
	lands := landActions(t, env)
	if len(lands) != 2 {
		t.Fatalf("land actions after wait = %+v, want the ended intent and a new failed attempt", lands)
	}
	if lands[0].Status != string(actionFailed) {
		t.Errorf("first intent status = %q, want failed", lands[0].Status)
	}
	if res := landingActionResult(t, lands[0]); res.ErrorKind != "unconfirmed" {
		t.Errorf("first intent result = %+v, want unconfirmed", res)
	}
	if lands[1].Status != string(actionFailed) {
		t.Errorf("second intent status = %q, want failed", lands[1].Status)
	}
	if res := landingActionResult(t, lands[1]); res.ErrorKind != "auth-error" {
		t.Errorf("second intent result = %+v, want auth-error", res)
	}
	if pending := pendingLandActions(t, env); len(pending) != 0 {
		t.Errorf("pending intents after wait = %+v, want none", pending)
	}
	requireCancelSucceeds(t, env, seg.ID)
}

func TestUnknownLandingIntentEndedAllowsCancel(t *testing.T) {
	t.Run("422 without fast forward ends intent and cancel succeeds", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			return &github.Error{Kind: github.GitHub, Status: 422, Message: "Validation Failed"}
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionFailed) {
			t.Fatalf("land actions = %+v, want one failed", lands)
		}
		if res := landingActionResult(t, lands[0]); res.ErrorKind != "github-error" {
			t.Errorf("result = %+v, want github-error", res)
		}
		requireCancelSucceeds(t, env, seg.ID)
	})

	t.Run("paused unknown landing after wait allows cancel", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if pending := pendingLandActions(t, env); len(pending) != 1 {
			t.Fatalf("pending land actions = %+v, want one", pending)
		}
		pause, err := env.svc.Pause(context.Background(), PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"})
		if err != nil {
			t.Fatalf("Pause: %v", err)
		}
		if pause.LandingSegmentID != seg.ID {
			t.Errorf("pause landing_segment_id = %d, want %d", pause.LandingSegmentID, seg.ID)
		}
		requireCancelRefusedUnknown(t, env, seg.ID)

		env.clk.Advance(45 * time.Second)
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 {
			t.Errorf("UpdateRef attempts = %d, want 1 while paused", len(attempts))
		}
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionFailed) {
			t.Fatalf("land actions after wait = %+v, want one failed unconfirmed", lands)
		}
		if res := landingActionResult(t, lands[0]); res.ErrorKind != "unconfirmed" {
			t.Errorf("result = %+v, want unconfirmed", res)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("segment after wait = state %q ended %v, want passed", got.State, got.Ended)
		}
		requireCancelSucceeds(t, env, seg.ID)
	})
}

func TestTickUnknownWaitCountsFromMostRecentAttempt(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
	})
	requireUnknownAt := func(want time.Time) {
		t.Helper()
		pending := pendingLandActions(t, env)
		if len(pending) != 1 {
			t.Fatalf("pending land actions = %+v, want one", pending)
		}
		res := landingActionResult(t, pending[0])
		if res.UnknownAt == nil || !res.UnknownAt.Equal(want) {
			t.Fatalf("unknown_at = %v, want %v", res.UnknownAt, want)
		}
	}

	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	requireUnknownAt(env.now)
	for i := 1; i <= 2; i++ {
		env.clk.Advance(20 * time.Second)
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		requireUnknownAt(env.now.Add(time.Duration(i*20) * time.Second))
	}
	lastAttempt := env.now.Add(40 * time.Second)
	pause, err := env.svc.Pause(context.Background(), PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"})
	if err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if pause.LandingSegmentID != seg.ID {
		t.Errorf("pause landing_segment_id = %d, want %d", pause.LandingSegmentID, seg.ID)
	}

	env.clk.Advance(6 * time.Second)
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	if pending := pendingLandActions(t, env); len(pending) != 1 {
		t.Fatalf("pending land actions before 45s from last attempt = %+v, want one", pending)
	}
	requireCancelRefusedUnknown(t, env, seg.ID)

	env.clk.Advance(39 * time.Second)
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	lands := landActions(t, env)
	if len(lands) != 1 || lands[0].Status != string(actionFailed) {
		t.Fatalf("land actions after wait = %+v, want one failed unconfirmed", lands)
	}
	if res := landingActionResult(t, lands[0]); res.ErrorKind != "unconfirmed" {
		t.Errorf("result = %+v, want unconfirmed", res)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Errorf("segment after wait = state %q ended %v, want passed", got.State, got.Ended)
	}
	if got := env.clk.Now(); !got.Equal(lastAttempt.Add(45 * time.Second)) {
		t.Errorf("wait ended at %v, want %v", got, lastAttempt.Add(45*time.Second))
	}
	requireCancelSucceeds(t, env, seg.ID)
}

func TestRecordPushResultDeterminateFailuresAndRetries(t *testing.T) {
	cases := []struct {
		name          string
		pushErr       error
		wantErrorKind string
		wantTickErr   bool
	}{
		{
			name:          "conflict head equals base is github error",
			pushErr:       &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "base-0"},
			wantErrorKind: "github-error",
		},
		{
			name:          "422 without fast forward marker is github error",
			pushErr:       &github.Error{Kind: github.GitHub, Status: 422, Message: "Validation Failed"},
			wantErrorKind: "github-error",
		},
		{
			name:          "rate limited response is rate limited",
			pushErr:       &github.Error{Kind: github.RateLimited, Status: 429, Message: "API rate limit exceeded"},
			wantErrorKind: "rate-limited",
		},
		{
			name:          "rate limit wait timeout without response is not sent",
			pushErr:       &github.Error{Kind: github.RateLimited, Status: 0, Message: "GitHub rate limit exceeded", RetryAfter: time.Hour},
			wantErrorKind: "not-sent",
		},
		{
			name:          "no response received is not sent",
			pushErr:       &github.Error{Kind: github.GitHub, Status: 0, Message: "GitHub request timed out"},
			wantErrorKind: "not-sent",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			env := newLandingTestEnv(t, nil)
			env.gh.setBranch("main", "base-0")
			env.seedTarget(t, "main", "base-0", nil)
			seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
			var mu sync.Mutex
			attempts := 0
			env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
				mu.Lock()
				attempts++
				n := attempts
				mu.Unlock()
				if n == 1 {
					return tc.pushErr
				}
				return nil
			})
			err := env.svc.TickNow(context.Background(), "main")
			if tc.wantTickErr && err == nil {
				t.Fatal("TickNow = nil, want error")
			}
			if !tc.wantTickErr && err != nil {
				t.Fatalf("TickNow: %v", err)
			}
			lands := landActions(t, env)
			if len(lands) != 1 || lands[0].Status != string(actionFailed) {
				t.Fatalf("land actions after failure = %+v, want one failed", lands)
			}
			res := landingActionResult(t, lands[0])
			if res.ErrorKind != tc.wantErrorKind {
				t.Errorf("error_kind = %q, want %q", res.ErrorKind, tc.wantErrorKind)
			}
			if env.loadSegment(t, seg.ID).State != "passed" {
				t.Errorf("segment landed after determinate failure")
			}
			requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
			lands = landActions(t, env)
			if len(lands) != 2 || lands[1].Status != string(actionDone) {
				t.Fatalf("land actions after retry = %+v, want failed then done", lands)
			}
			if env.loadSegment(t, seg.ID).State != "landed" {
				t.Errorf("segment did not land on retry")
			}
			mu.Lock()
			got := attempts
			mu.Unlock()
			if got != 2 {
				t.Errorf("UpdateRef attempts = %d, want 2", got)
			}
			env.waitIdle(t)
		})
	}

	t.Run("conflict with external head retries on later landing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			return &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "remote-head"}
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionFailed) {
			t.Fatalf("land actions = %+v, want one failed", lands)
		}
		if res := landingActionResult(t, lands[0]); res.ErrorKind != "conflict" || res.ConflictHead != "remote-head" {
			t.Errorf("result = %+v, want conflict remote-head", res)
		}
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 2 {
			t.Errorf("UpdateRef attempts = %d, want 2", len(attempts))
		}
		if lands := landActions(t, env); len(lands) != 2 {
			t.Errorf("land actions = %+v, want two", lands)
		}
	})
}

func TestRecordPushResultTimeoutAndCanceledContextWriteResult(t *testing.T) {
	t.Run("push timeout keeps intent pending", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.svc.pushTimeout = 20 * time.Millisecond
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		var mu sync.Mutex
		var deadlineFound bool
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			mu.Lock()
			_, deadlineFound = ctx.Deadline()
			mu.Unlock()
			<-ctx.Done()
			return ctx.Err()
		})
		started := time.Now()
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if elapsed := time.Since(started); elapsed > 2*time.Second {
			t.Errorf("push timeout took %v, want short timeout", elapsed)
		}
		mu.Lock()
		hasDeadline := deadlineFound
		mu.Unlock()
		if !hasDeadline {
			t.Error("UpdateRef context has no deadline")
		}
		pending := pendingLandActions(t, env)
		if len(pending) != 1 {
			t.Fatalf("land actions = %+v, want one pending", landActions(t, env))
		}
		if res := landingActionResult(t, pending[0]); res.UnknownAt == nil {
			t.Errorf("pending result = %+v, want unknown_at", res)
		}
	})

	t.Run("determinate failure is written after caller cancellation", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var callCtxMu sync.Mutex
		var callCtxErr error
		env.gh.setUpdateRefFn(func(callCtx context.Context, branch, sha string) error {
			cancel()
			callCtxMu.Lock()
			callCtxErr = callCtx.Err()
			callCtxMu.Unlock()
			env.svc.workCancel()
			time.Sleep(50 * time.Millisecond)
			return &github.Error{Kind: github.Auth, Status: 403, Message: "Forbidden"}
		})
		err := env.svc.TickNow(ctx, "main")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TickNow error = %v, want context.Canceled", err)
		}
		if err := actor.run(context.Background(), func() error { return nil }); err != nil {
			t.Fatalf("waiting for actor idle: %v", err)
		}
		callCtxMu.Lock()
		gotCallCtxErr := callCtxErr
		callCtxMu.Unlock()
		if gotCallCtxErr != nil {
			t.Errorf("UpdateRef context error after caller cancel = %v, want nil", gotCallCtxErr)
		}
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionFailed) {
			t.Fatalf("land actions after canceled failure = %+v, want one failed", lands)
		}
		if res := landingActionResult(t, lands[0]); res.ErrorKind != "auth-error" {
			t.Errorf("result = %+v, want auth-error", res)
		}
	})

	t.Run("success after caller cancellation records landing", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var callCtxMu sync.Mutex
		var callCtxErr error
		env.gh.setUpdateRefFn(func(callCtx context.Context, branch, sha string) error {
			cancel()
			callCtxMu.Lock()
			callCtxErr = callCtx.Err()
			callCtxMu.Unlock()
			env.svc.workCancel()
			time.Sleep(50 * time.Millisecond)
			return nil
		})
		err := env.svc.TickNow(ctx, "main")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TickNow error = %v, want context.Canceled", err)
		}
		if err := actor.run(context.Background(), func() error { return nil }); err != nil {
			t.Fatalf("waiting for actor idle: %v", err)
		}
		callCtxMu.Lock()
		gotCallCtxErr := callCtxErr
		callCtxMu.Unlock()
		if gotCallCtxErr != nil {
			t.Errorf("UpdateRef context error after caller cancel = %v, want nil", gotCallCtxErr)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
			t.Errorf("segment after canceled success = state %q ended %v, want landed", got.State, got.Ended)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" {
			t.Errorf("events = %+v, want one segment_landed", events)
		}
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionDone) {
			t.Errorf("land actions = %+v, want one done", lands)
		}
		env.waitIdle(t)
	})

	t.Run("bare canceled context keeps intent pending", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actor := env.actor(t, "main")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var callCtxMu sync.Mutex
		var callCtxErr error
		env.gh.setUpdateRefFn(func(callCtx context.Context, branch, sha string) error {
			cancel()
			callCtxMu.Lock()
			callCtxErr = callCtx.Err()
			callCtxMu.Unlock()
			env.svc.workCancel()
			time.Sleep(50 * time.Millisecond)
			return context.Canceled
		})
		err := env.svc.TickNow(ctx, "main")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TickNow error = %v, want context.Canceled", err)
		}
		if err := actor.run(context.Background(), func() error { return nil }); err != nil {
			t.Fatalf("waiting for actor idle: %v", err)
		}
		callCtxMu.Lock()
		gotCallCtxErr := callCtxErr
		callCtxMu.Unlock()
		if gotCallCtxErr != nil {
			t.Errorf("UpdateRef context error after caller cancel = %v, want nil", gotCallCtxErr)
		}
		pending := pendingLandActions(t, env)
		if len(pending) != 1 {
			t.Fatalf("land actions after bare canceled context = %+v, want one pending", landActions(t, env))
		}
		if res := landingActionResult(t, pending[0]); res.UnknownAt == nil || !res.UnknownAt.Equal(env.now) {
			t.Errorf("pending result = %+v, want unknown_at %v", res, env.now)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("segment = state %q ended %v, want passed", got.State, got.Ended)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none", events)
		}
	})

	t.Run("prior unknown restored after caller cancellation", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		originalUnknownAt := env.now.Add(-10 * time.Second)
		intentID := seedUnknownLandIntent(t, env, seg, originalUnknownAt)
		actor := env.actor(t, "main")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var callCtxMu sync.Mutex
		var callCtxErr error
		env.gh.setUpdateRefFn(func(callCtx context.Context, branch, sha string) error {
			cancel()
			callCtxMu.Lock()
			callCtxErr = callCtx.Err()
			callCtxMu.Unlock()
			env.svc.workCancel()
			time.Sleep(50 * time.Millisecond)
			return &github.Error{Kind: github.Auth, Status: 403, Message: "Forbidden"}
		})
		err := env.svc.TickNow(ctx, "main")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TickNow error = %v, want context.Canceled", err)
		}
		if err := actor.run(context.Background(), func() error { return nil }); err != nil {
			t.Fatalf("waiting for actor idle: %v", err)
		}
		callCtxMu.Lock()
		gotCallCtxErr := callCtxErr
		callCtxMu.Unlock()
		if gotCallCtxErr != nil {
			t.Errorf("UpdateRef context error after caller cancel = %v, want nil", gotCallCtxErr)
		}
		row := env.loadActionRow(t, intentID)
		if row.Status != string(actionPending) {
			t.Fatalf("land action status = %q, want pending", row.Status)
		}
		if res := landingActionResult(t, row); res.UnknownAt == nil || !res.UnknownAt.Equal(originalUnknownAt) {
			t.Errorf("result = %+v, want restored unknown_at %v", res, originalUnknownAt)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("segment = state %q ended %v, want passed", got.State, got.Ended)
		}
	})
}

func TestTickHeadEqualsSegmentHeadRecordsLandedDespiteLaterBranchErrorOrPause(t *testing.T) {
	t.Run("later check credential error keeps landed segment", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
		seg1 := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-10*time.Second))
		seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "checking", "segment", nil, env.now)
		env.gh.setRequiredError(&github.Error{Kind: github.Auth, Status: 401, Message: "bad credentials"})
		env.svc.tickExtension = &pipelineDeps{svc: env.svc, arb: env.arb, act: env.act, repoRoot: env.svc.repoRoot, failureTimeout: env.cfg.FailureTimeout}

		err := env.svc.TickNow(context.Background(), "main")
		if err == nil {
			t.Fatal("TickNow = nil, want auth problem from check polling")
		}
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:auth-error" || status != 502 {
			t.Errorf("problem = %s/%d, want auth-error/502", code, status)
		}
		if got := env.loadSegment(t, seg1.ID); got.State != "landed" || got.Ended == nil {
			t.Errorf("first segment = state %q ended %v, want landed", got.State, got.Ended)
		}
		if got := env.loadSegment(t, seg2.ID); got.State != "checking" {
			t.Errorf("second segment = state %q, want checking", got.State)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "head-1" || target.LastLandedHead != "head-1" {
			t.Errorf("target = %+v, want head-1 baseline", target)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" || events[0].SegmentID != seg1.ID {
			t.Errorf("events = %+v, want one segment_landed", events)
		}
		env.waitIdle(t)
	})

	t.Run("paused target still records landed segment", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		pausedAt := env.now.Add(-time.Minute)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) {
			row.NextBase = "head-1"
			row.Paused = true
			row.PausedSince = &pausedAt
			row.PausedReason = "maintenance"
		})
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		seedUnknownLandIntent(t, env, seg, env.now.Add(-time.Second))
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
			t.Errorf("segment = state %q ended %v, want landed", got.State, got.Ended)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "head-1" || target.LastLandedHead != "head-1" {
			t.Errorf("target = %+v, want landed head-1", target)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" {
			t.Errorf("events = %+v, want one segment_landed", events)
		}
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionDone) {
			t.Errorf("land actions = %+v, want pending intent done", lands)
		}
		env.waitIdle(t)
	})

	t.Run("judged landing releases reservation and wakes cleanup", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		max := 5
		env.arb = newArbiter(nil, &max)
		env.hook.arb = env.arb
		pr := 712
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", &pr, env.now)
		env.arb.Submit(segmentCandidate{
			Target: "main", SegmentID: int(seg.ID), Kind: "segment", AcceptedAt: env.now,
			Pools: map[string]int{"hosted": 1},
		})
		if grants := env.arb.Admit(env.now); len(grants) != 1 {
			t.Fatalf("grants = %+v, want one reservation", grants)
		}
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		env.arb.mu.Lock()
		_, reserved := env.arb.reservations[arbiterReservationKey{Target: "main", SegmentID: int(seg.ID), Pool: "hosted"}]
		env.arb.mu.Unlock()
		if reserved {
			t.Error("reservation still held after judged landing")
		}
		env.waitIdle(t)
		if closed := env.gh.closedCheckRequests(); len(closed) != 1 || closed[0] != pr {
			t.Errorf("closed check requests = %v, want [%d]", closed, pr)
		}
		if deleted := env.gh.deletedBranchCalls(); len(deleted) != 1 || deleted[0] != seg.Branch {
			t.Errorf("deleted branches = %v, want [%s]", deleted, seg.Branch)
		}
	})
}

func TestTickUnknownLandingLostResponseThenExternal(t *testing.T) {
	t.Run("diverged conflict keeps intent then fails unconfirmed and voids", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			return &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "external", MayHaveSucceeded: true}
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if pending := pendingLandActions(t, env); len(pending) != 1 {
			t.Fatalf("land actions after unknown conflict = %+v, want one pending", landActions(t, env))
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" {
			t.Fatalf("segment after unknown conflict = %q, want passed", got.State)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Fatalf("events after unknown conflict = %+v, want none", events)
		}

		env.gh.setBranch("main", "external")
		env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
			if base == "head-1" && head == "external" {
				return github.CommitDiverged, nil
			}
			return github.CommitDiverged, nil
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 {
			t.Errorf("UpdateRef attempts = %d, want 1", len(attempts))
		}
		if got := env.loadSegment(t, seg.ID); got.State != "voided" || got.Ended == nil {
			t.Errorf("segment = state %q ended %v, want voided", got.State, got.Ended)
		}
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionFailed) {
			t.Fatalf("land actions = %+v, want one failed", lands)
		}
		if res := landingActionResult(t, lands[0]); res.ErrorKind != "unconfirmed" {
			t.Errorf("result = %+v, want unconfirmed", res)
		}
		events := env.events(t, "main")
		if len(events) != 2 || events[0].Type != "segment_voided" || events[1].Type != "target_changed_externally" {
			t.Fatalf("events = %+v, want segment_voided then target_changed_externally", events)
		}
		if events[0].Reason != "target_changed" {
			t.Errorf("void reason = %q, want target_changed", events[0].Reason)
		}
		payloads := env.eventPayloads(t, "main")
		changed := payloads[1]
		if changed["previous_head"] != "base-0" || changed["new_head"] != "external" {
			t.Errorf("external payload = %v", changed)
		}
		if got := tickJSONInt64s(t, changed["voided_segments"]); len(got) != 1 || got[0] != seg.ID {
			t.Errorf("voided_segments = %v, want [%d]", got, seg.ID)
		}
		target := env.loadTarget(t, "main")
		if target.TargetHead != "external" || target.LastLandedHead != "external" || target.NextBase != "external" {
			t.Errorf("target = %+v, want external", target)
		}
	})

	t.Run("head containing segment head records landed then external in order", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
		seg1 := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-30*time.Second))
		seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now)
		seedUnknownLandIntent(t, env, seg1, env.now.Add(-10*time.Second))

		env.gh.setBranch("main", "external")
		env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
			if base == "head-1" && head == "external" {
				return github.CommitAhead, nil
			}
			return github.CommitDiverged, nil
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %v, want none", attempts)
		}
		if got := env.loadSegment(t, seg1.ID); got.State != "landed" || got.Ended == nil {
			t.Errorf("seg1 = state %q ended %v, want landed", got.State, got.Ended)
		}
		if got := env.loadSegment(t, seg2.ID); got.State != "voided" || got.Ended == nil {
			t.Errorf("seg2 = state %q ended %v, want voided", got.State, got.Ended)
		}
		events := env.events(t, "main")
		wantTypes := []string{"segment_landed", "segment_voided", "target_changed_externally"}
		if len(events) != len(wantTypes) {
			t.Fatalf("events = %+v, want %v", events, wantTypes)
		}
		for i, want := range wantTypes {
			if events[i].Type != want || !events[i].At.Equal(env.now) {
				t.Errorf("event %d = %+v, want %s at %v", i, events[i], want, env.now)
			}
		}
		payloads := env.eventPayloads(t, "main")
		changed := payloads[2]
		if changed["previous_head"] != "head-1" || changed["new_head"] != "external" {
			t.Errorf("external payload = %v, want previous head-1 new external", changed)
		}
		if got := tickJSONInt64s(t, changed["voided_segments"]); len(got) != 1 || got[0] != seg2.ID {
			t.Errorf("voided_segments = %v, want [%d] excluding landed segment", got, seg2.ID)
		}
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionDone) {
			t.Fatalf("land actions = %+v, want one done", lands)
		}
		env.waitIdle(t)
	})

	t.Run("unknown conflict then compare ahead records landed then external", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
		seg1 := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-30*time.Second))
		seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now)
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			return &github.Error{Kind: github.Conflict, Status: 422, Message: "Update is not a fast forward", CurrentHead: "external", MayHaveSucceeded: true}
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if pending := pendingLandActions(t, env); len(pending) != 1 {
			t.Fatalf("land actions after unknown conflict = %+v, want one pending", landActions(t, env))
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Fatalf("events after unknown conflict = %+v, want none", events)
		}

		env.gh.setBranch("main", "external")
		env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
			if base == "head-1" && head == "external" {
				return github.CommitAhead, nil
			}
			return github.CommitDiverged, nil
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if got := env.loadSegment(t, seg1.ID); got.State != "landed" || got.Ended == nil {
			t.Errorf("seg1 = state %q ended %v, want landed", got.State, got.Ended)
		}
		if got := env.loadSegment(t, seg2.ID); got.State != "voided" || got.Ended == nil {
			t.Errorf("seg2 = state %q ended %v, want voided", got.State, got.Ended)
		}
		events := env.events(t, "main")
		wantTypes := []string{"segment_landed", "segment_voided", "target_changed_externally"}
		if len(events) != len(wantTypes) {
			t.Fatalf("events = %+v, want %v", events, wantTypes)
		}
		for i, want := range wantTypes {
			if events[i].Type != want {
				t.Errorf("event %d = %+v, want %s", i, events[i], want)
			}
		}
		payloads := env.eventPayloads(t, "main")
		changed := payloads[2]
		if changed["previous_head"] != "head-1" || changed["new_head"] != "external" {
			t.Errorf("external payload = %v, want previous head-1 new external", changed)
		}
		if got := tickJSONInt64s(t, changed["voided_segments"]); len(got) != 1 || got[0] != seg2.ID {
			t.Errorf("voided_segments = %v, want [%d]", got, seg2.ID)
		}
		lands := landActions(t, env)
		if len(lands) != 1 || lands[0].Status != string(actionDone) {
			t.Fatalf("land actions = %+v, want one done", lands)
		}
		env.waitIdle(t)
	})
}

func TestTickUnknownLandingAncestryUndeterminedWait(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*landingTestEnv)
	}{
		{
			name: "ancestor",
			setup: func(env *landingTestEnv) {
				env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
					return github.CommitBehind, nil
				})
			},
		},
		{
			name: "undeterminable",
			setup: func(env *landingTestEnv) {
				env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
					return "", errors.New("compare unavailable")
				})
			},
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			env := newLandingTestEnv(t, nil)
			logs := &syncBuffer{}
			env.svc.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
			env.gh.setBranch("main", "base-0")
			env.seedTarget(t, "main", "base-0", nil)
			seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
			seedUnknownLandIntent(t, env, seg, env.now.Add(-10*time.Second))
			env.gh.setBranch("main", "other-head")
			tc.setup(env)

			requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
			if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
				t.Errorf("segment before wait = state %q ended %v, want passed", got.State, got.Ended)
			}
			if events := env.events(t, "main"); len(events) != 0 {
				t.Errorf("events before wait = %+v, want none", events)
			}
			if pending := pendingLandActions(t, env); len(pending) != 1 {
				t.Errorf("pending before wait = %+v, want one", pending)
			}
			if target := env.loadTarget(t, "main"); target.TargetHead != "base-0" || target.LastLandedHead != "base-0" {
				t.Errorf("target before wait = %+v, want unchanged base-0", target)
			}
			if !strings.Contains(logs.String(), "could not be confirmed") {
				t.Errorf("warn log = %q, want confirmation warning", logs.String())
			}

			env.clk.Advance(40 * time.Second)
			requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
			if got := env.loadSegment(t, seg.ID); got.State != "voided" || got.Ended == nil {
				t.Errorf("segment after wait = state %q ended %v, want voided", got.State, got.Ended)
			}
			lands := landActions(t, env)
			if len(lands) != 1 || lands[0].Status != string(actionFailed) {
				t.Fatalf("land actions = %+v, want one failed", lands)
			}
			if res := landingActionResult(t, lands[0]); res.ErrorKind != "unconfirmed" {
				t.Errorf("result = %+v, want unconfirmed", res)
			}
			events := env.events(t, "main")
			if len(events) != 2 || events[0].Type != "segment_voided" || events[1].Type != "target_changed_externally" {
				t.Fatalf("events = %+v, want voided then external", events)
			}
			target := env.loadTarget(t, "main")
			if target.TargetHead != "other-head" || target.LastLandedHead != "other-head" || target.NextBase != "other-head" {
				t.Errorf("target after wait = %+v, want other-head", target)
			}
		})
	}
}

func TestTickUnknownLandingBranchChangedDeferred(t *testing.T) {
	cases := []struct {
		name  string
		setup func(env *landingTestEnv, seg1, seg2 segmentRow)
	}{
		{
			name: "changed",
			setup: func(env *landingTestEnv, seg1, seg2 segmentRow) {
				env.gh.setBranch(seg1.Branch, "changed-1")
				env.gh.setBranch(seg2.Branch, "changed-2")
			},
		},
		{
			name: "deleted",
			setup: func(env *landingTestEnv, seg1, seg2 segmentRow) {
				env.gh.removeBranch(seg1.Branch)
				env.gh.removeBranch(seg2.Branch)
			},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			env := newLandingTestEnv(t, nil)
			env.gh.setBranch("main", "base-0")
			env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
			seg1 := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-30*time.Second))
			seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now.Add(-20*time.Second))
			originalUnknownAt := env.now.Add(-10 * time.Second)
			intentID := seedUnknownLandIntent(t, env, seg1, originalUnknownAt)
			tc.setup(env, seg1, seg2)

			requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
			if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
				t.Errorf("UpdateRef attempts before wait = %+v, want none", attempts)
			}
			if got := env.loadSegment(t, seg1.ID); got.State != "passed" || got.Ended != nil {
				t.Errorf("seg1 before wait = state %q ended %v, want passed", got.State, got.Ended)
			}
			if got := env.loadSegment(t, seg2.ID); got.State != "voided" || got.Ended == nil {
				t.Errorf("seg2 before wait = state %q ended %v, want voided", got.State, got.Ended)
			}
			events := env.events(t, "main")
			if len(events) != 1 || events[0].Type != "segment_voided" || events[0].SegmentID != seg2.ID || events[0].Reason != "branch_changed" {
				t.Errorf("events before wait = %+v, want only seg2 branch_changed", events)
			}
			row := env.loadActionRow(t, intentID)
			if row.Status != string(actionPending) {
				t.Errorf("intent status before wait = %q, want pending", row.Status)
			}
			if res := landingActionResult(t, row); res.UnknownAt == nil || !res.UnknownAt.Equal(originalUnknownAt) {
				t.Errorf("unknown_at before wait = %v, want unchanged %v", res.UnknownAt, originalUnknownAt)
			}

			env.clk.Advance(40 * time.Second)
			requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
			if got := env.loadSegment(t, seg1.ID); got.State != "voided" || got.Ended == nil {
				t.Errorf("seg1 after wait = state %q ended %v, want voided", got.State, got.Ended)
			}
			events = env.events(t, "main")
			if len(events) != 2 || events[1].Type != "segment_voided" || events[1].SegmentID != seg1.ID || events[1].Reason != "branch_changed" {
				t.Errorf("events after wait = %+v, want seg1 branch_changed", events)
			}
			if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
				t.Errorf("UpdateRef attempts after wait = %+v, want none", attempts)
			}
			row = env.loadActionRow(t, intentID)
			if row.Status != string(actionFailed) {
				t.Errorf("intent status after wait = %q, want failed", row.Status)
			}
			if res := landingActionResult(t, row); res.ErrorKind != "unconfirmed" {
				t.Errorf("result after wait = %+v, want unconfirmed", res)
			}
		})
	}
}

func TestTickReadStartTimeUsedForWaitPeriod(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	seedUnknownLandIntent(t, env, seg, env.now.Add(-30*time.Second))
	var once sync.Once
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch == "main" {
			once.Do(func() { env.clk.Advance(20 * time.Second) })
		}
		return "", nil, false
	})
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		return &github.Error{Kind: github.GitHub, Status: 502, Message: "lost response", MayHaveSucceeded: true}
	})
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	lands := landActions(t, env)
	if len(lands) != 1 || lands[0].Status != string(actionPending) {
		t.Fatalf("land actions = %+v, want one pending intent", lands)
	}
	if res := landingActionResult(t, lands[0]); res.ErrorKind == "unconfirmed" {
		t.Errorf("result = %+v, want not unconfirmed", res)
	}
	if res := landingActionResult(t, lands[0]); res.UnknownAt == nil || !res.UnknownAt.Equal(env.now.Add(20*time.Second)) {
		t.Errorf("unknown_at = %v, want latest attempt start %v", res.UnknownAt, env.now.Add(20*time.Second))
	}
}

func TestLandingReusedIntentWritesUnknownAtBeforeRemote(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)

	var (
		mu              sync.Mutex
		attempts        int
		secondUnknownAt *time.Time
		secondStatus    string
		secondResultErr error
		secondIntentID  int64
		secondRows      int
	)
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		mu.Lock()
		attempts++
		attempt := attempts
		mu.Unlock()
		if attempt == 1 {
			return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
		}
		rows, err := listLandActions(env.svc, env.db, env.repo, "main")
		if err != nil {
			mu.Lock()
			secondResultErr = err
			mu.Unlock()
			return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
		}
		var pending []actionRow
		for _, row := range rows {
			if row.Status == string(actionPending) {
				pending = append(pending, row)
			}
		}
		mu.Lock()
		secondRows = len(pending)
		if len(pending) == 1 {
			secondIntentID = pending[0].ID
			res := storedActionResult(pending[0].Result)
			secondStatus = pending[0].Status
			secondUnknownAt = res.UnknownAt
		}
		mu.Unlock()
		return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
	})

	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	env.clk.Advance(20 * time.Second)
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))

	mu.Lock()
	defer mu.Unlock()
	if secondResultErr != nil {
		t.Fatalf("reading actions during second UpdateRef: %v", secondResultErr)
	}
	if attempts != 2 {
		t.Errorf("UpdateRef attempts = %d, want 2", attempts)
	}
	if secondRows != 1 {
		t.Fatalf("pending land actions during second UpdateRef = %d, want 1", secondRows)
	}
	if secondStatus != string(actionPending) {
		t.Errorf("intent status during second UpdateRef = %q, want pending", secondStatus)
	}
	wantStarted := env.now.Add(20 * time.Second)
	if secondUnknownAt == nil || !secondUnknownAt.Equal(wantStarted) {
		t.Errorf("unknown_at during second UpdateRef = %v, want this attempt start %v", secondUnknownAt, wantStarted)
	}
	if secondIntentID <= 0 {
		t.Errorf("reused intent id = %d, want positive", secondIntentID)
	}
	after := env.loadActionRow(t, secondIntentID)
	if after.ID != secondIntentID {
		t.Errorf("stored intent id = %d, want %d", after.ID, secondIntentID)
	}
	if res := landingActionResult(t, after); res.UnknownAt == nil || !res.UnknownAt.Equal(wantStarted) {
		t.Errorf("stored unknown_at after second attempt = %v, want %v", res.UnknownAt, wantStarted)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Errorf("segment = state %q ended %v, want passed", got.State, got.Ended)
	}
}

func TestTickUnknownLandingPausedAfterWaitThenResume(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	pausedAt := env.now.Add(-time.Minute)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) {
		row.Paused = true
		row.PausedSince = &pausedAt
		row.PausedReason = "maintenance"
	})
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	seedUnknownLandIntent(t, env, seg, env.now.Add(-50*time.Second))
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
		t.Errorf("UpdateRef attempts while paused = %+v, want none", attempts)
	}
	lands := landActions(t, env)
	if len(lands) != 1 || lands[0].Status != string(actionFailed) {
		t.Fatalf("land actions after wait = %+v, want failed unconfirmed", lands)
	}
	if res := landingActionResult(t, lands[0]); res.ErrorKind != "unconfirmed" {
		t.Errorf("result = %+v, want unconfirmed", res)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" {
		t.Fatalf("segment while paused = %q, want passed", got.State)
	}

	target := env.loadTarget(t, "main")
	target.Paused = false
	target.PausedSince = nil
	target.PausedReason = ""
	if err := env.st.updateTarget(env.db, target); err != nil {
		t.Fatalf("resuming target: %v", err)
	}
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	if got := env.loadSegment(t, seg.ID); got.State != "landed" {
		t.Errorf("segment after resume = %q, want landed", got.State)
	}
	if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].SHA != "head-1" {
		t.Errorf("UpdateRef attempts after resume = %+v, want one head-1", attempts)
	}
	lands = landActions(t, env)
	if len(lands) != 2 || lands[1].Status != string(actionDone) {
		t.Errorf("land actions after resume = %+v, want failed then done", lands)
	}
	env.waitIdle(t)
}

func TestTickAncestryPrefersLocalGitAndFallsBack(t *testing.T) {
	t.Run("local git ahead relation does not call compare", func(t *testing.T) {
		repo := newTestGitRepo(t)
		base := repo.Commit("main", map[string]string{"a.txt": "a\n"})
		segHead := repo.Commit("main", map[string]string{"b.txt": "b\n"})
		observed := repo.Commit("main", map[string]string{"c.txt": "c\n"})
		env := newLandingTestEnv(t, nil)
		env.svc.repoRoot = repo.Dir()
		env.gh.setBranch("main", base)
		env.seedTarget(t, "main", base, nil)
		seg := env.seedSegment(t, "main", "train/main/1", base, segHead, "passed", "segment", nil, env.now)
		seedUnknownLandIntent(t, env, seg, env.now.Add(-10*time.Second))
		compareCalls := 0
		var mu sync.Mutex
		env.gh.setCompareFn(func(b, h string) (github.CommitRelation, error) {
			mu.Lock()
			compareCalls++
			mu.Unlock()
			return github.CommitDiverged, nil
		})
		env.gh.setBranch("main", observed)

		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		mu.Lock()
		calls := compareCalls
		mu.Unlock()
		if calls != 0 {
			t.Errorf("CompareCommits calls = %d, want 0 when both commits are local", calls)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "landed" {
			t.Errorf("segment = %q, want landed", got.State)
		}
		events := env.events(t, "main")
		if len(events) != 2 || events[0].Type != "segment_landed" || events[1].Type != "target_changed_externally" {
			t.Fatalf("events = %+v, want landed then external", events)
		}
		env.waitIdle(t)
	})

	t.Run("local git behind relation stops within wait", func(t *testing.T) {
		repo := newTestGitRepo(t)
		base := repo.Commit("main", map[string]string{"a.txt": "a\n"})
		observed := repo.Commit("main", map[string]string{"b.txt": "b\n"})
		segHead := repo.Commit("main", map[string]string{"c.txt": "c\n"})
		env := newLandingTestEnv(t, nil)
		env.svc.repoRoot = repo.Dir()
		env.gh.setBranch("main", base)
		env.seedTarget(t, "main", base, nil)
		seg := env.seedSegment(t, "main", "train/main/1", base, segHead, "passed", "segment", nil, env.now)
		seedUnknownLandIntent(t, env, seg, env.now.Add(-10*time.Second))
		compareCalls := 0
		var mu sync.Mutex
		env.gh.setCompareFn(func(b, h string) (github.CommitRelation, error) {
			mu.Lock()
			compareCalls++
			mu.Unlock()
			return github.CommitDiverged, nil
		})
		env.gh.setBranch("main", observed)

		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		mu.Lock()
		calls := compareCalls
		mu.Unlock()
		if calls != 0 {
			t.Errorf("CompareCommits calls = %d, want 0", calls)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "passed" {
			t.Errorf("segment = %q, want passed", got.State)
		}
		if events := env.events(t, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none", events)
		}
	})

	t.Run("missing local commits fall back to compare", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		seedUnknownLandIntent(t, env, seg, env.now.Add(-10*time.Second))
		env.gh.setBranch("main", "observed")
		var mu sync.Mutex
		compareCalls := 0
		env.gh.setCompareFn(func(b, h string) (github.CommitRelation, error) {
			mu.Lock()
			compareCalls++
			mu.Unlock()
			return github.CommitDiverged, nil
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		mu.Lock()
		calls := compareCalls
		mu.Unlock()
		if calls != 1 {
			t.Errorf("CompareCommits calls = %d, want 1", calls)
		}
		if got := env.loadSegment(t, seg.ID); got.State != "voided" {
			t.Errorf("segment = %q, want voided", got.State)
		}
	})
}

func TestTickAncestryRunsOutsideWriteTransaction(t *testing.T) {
	t.Run("blocked compare does not block another target cancel", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		seedUnknownLandIntent(t, env, seg, env.now.Add(-10*time.Second))
		env.gh.setBranch("main", "other-head")

		env.seedTarget(t, "integ/other", "other-base", nil)
		otherSeg := env.seedSegment(t, "integ/other", "train/integ/other/1", "other-base", "other-head", "accepted", "segment", nil, env.now)

		entered := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseCompare := func() { releaseOnce.Do(func() { close(release) }) }
		defer releaseCompare()
		var enterOnce sync.Once
		env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
			enterOnce.Do(func() { close(entered) })
			<-release
			return github.CommitDiverged, nil
		})

		tickDone := make(chan error, 1)
		go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
		select {
		case <-entered:
		case <-time.After(testHangTimeout):
			t.Fatal("timed out waiting for CompareCommits to start")
		}

		type cancelResult struct {
			resp CancelResponse
			err  error
		}
		cancelDone := make(chan cancelResult, 1)
		started := time.Now()
		go func() {
			resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: otherSeg.ID, Reason: "stop", RequestedBy: "tester"})
			cancelDone <- cancelResult{resp: resp, err: err}
		}()
		var result cancelResult
		select {
		case result = <-cancelDone:
		case <-time.After(2 * time.Second):
			releaseCompare()
			t.Fatal("Cancel on another target blocked while ancestry comparison was running")
		}
		if err := result.err; err != nil {
			releaseCompare()
			t.Fatalf("Cancel on another target: %v", err)
		}
		if elapsed := time.Since(started); elapsed >= 2*time.Second {
			t.Errorf("Cancel took %v, want under 2s while compare blocked", elapsed)
		}
		if len(result.resp.VoidedSegments) != 1 || result.resp.VoidedSegments[0] != otherSeg.ID {
			t.Errorf("cancel voided segments = %v, want [%d]", result.resp.VoidedSegments, otherSeg.ID)
		}
		releaseCompare()
		select {
		case err := <-tickDone:
			if err != nil {
				t.Fatalf("TickNow main: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("timed out waiting for main tick after compare released")
		}
	})

	t.Run("clock advance during compare uses read time for observed_at and transaction time for events", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		seedUnknownLandIntent(t, env, seg, env.now.Add(-10*time.Second))
		env.gh.setBranch("main", "other-head")
		var advanceOnce sync.Once
		env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
			advanceOnce.Do(func() { env.clk.Advance(10 * time.Second) })
			return github.CommitDiverged, nil
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		committed := env.now.Add(10 * time.Second)
		events := env.events(t, "main")
		if len(events) != 2 || events[0].Type != "segment_voided" || events[1].Type != "target_changed_externally" {
			t.Fatalf("events = %+v, want voided then target_changed_externally", events)
		}
		for i, event := range events {
			if !event.At.Equal(committed) {
				t.Errorf("event %d at = %v, want transaction time %v", i, event.At, committed)
			}
		}
		target := env.loadTarget(t, "main")
		if target.ObservedAt == nil || !target.ObservedAt.Equal(env.now) || !target.Updated.Equal(committed) {
			t.Errorf("target observed=%v updated=%v, want observed %v updated %v", target.ObservedAt, target.Updated, env.now, committed)
		}
	})

	t.Run("dependency change during compare aborts round without writing", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(t *testing.T, env *landingTestEnv, seg segmentRow, intentID int64, unknownAt time.Time)
		}{
			{
				name: "last landed head changed",
				mutate: func(t *testing.T, env *landingTestEnv, _ segmentRow, _ int64, _ time.Time) {
					t.Helper()
					target := env.loadTarget(t, "main")
					target.LastLandedHead = "changed-head"
					if err := env.st.updateTarget(env.db, target); err != nil {
						t.Fatalf("updating target dependency: %v", err)
					}
				},
			},
			{
				name: "intent unknown_at changed",
				mutate: func(t *testing.T, env *landingTestEnv, _ segmentRow, intentID int64, unknownAt time.Time) {
					t.Helper()
					changed := unknownAt.Add(time.Second)
					raw, err := json.Marshal(actionResult{UnknownAt: &changed})
					if err != nil {
						t.Fatalf("encoding result: %v", err)
					}
					if err := env.db.Table("actions").Where("id = ?", intentID).Update("result", string(raw)).Error; err != nil {
						t.Fatalf("updating intent unknown_at: %v", err)
					}
				},
			},
			{
				name: "intent id changed",
				mutate: func(t *testing.T, env *landingTestEnv, seg segmentRow, intentID int64, unknownAt time.Time) {
					t.Helper()
					row := env.loadActionRow(t, intentID)
					rawResult, err := json.Marshal(actionResult{UnknownAt: &unknownAt})
					if err != nil {
						t.Fatalf("encoding result: %v", err)
					}
					replacement, err := env.st.insertAction(env.db, actionRow{
						Repo:    row.Repo,
						Target:  row.Target,
						Kind:    row.Kind,
						Intent:  row.Intent,
						Result:  string(rawResult),
						Status:  string(actionPending),
						Created: row.Created,
					})
					if err != nil {
						t.Fatalf("inserting replacement intent: %v", err)
					}
					if replacement == intentID {
						t.Fatalf("replacement intent id = %d, want a new row", replacement)
					}
					if err := env.db.Table("actions").Where("id = ?", intentID).
						Updates(map[string]any{"status": string(actionFailed), "result": `{"error_kind":"segment-ended"}`}).Error; err != nil {
						t.Fatalf("ending original intent: %v", err)
					}
				},
			},
			{
				name: "first segment head changed",
				mutate: func(t *testing.T, env *landingTestEnv, seg segmentRow, _ int64, _ time.Time) {
					t.Helper()
					row := env.loadSegment(t, seg.ID)
					row.Head = "changed-head"
					if err := env.st.updateSegment(env.db, row); err != nil {
						t.Fatalf("updating segment head: %v", err)
					}
				},
			},
		}
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				env := newLandingTestEnv(t, nil)
				env.gh.setBranch("main", "base-0")
				env.seedTarget(t, "main", "base-0", nil)
				seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
				unknownAt := env.now.Add(-10 * time.Second)
				intentID := seedUnknownLandIntent(t, env, seg, unknownAt)
				env.gh.setBranch("main", "other-head")

				entered := make(chan struct{})
				release := make(chan struct{})
				var enterOnce sync.Once
				var releaseOnce sync.Once
				releaseCompare := func() { releaseOnce.Do(func() { close(release) }) }
				defer releaseCompare()
				env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
					enterOnce.Do(func() { close(entered) })
					<-release
					return github.CommitDiverged, nil
				})

				tickDone := make(chan error, 1)
				go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
				select {
				case <-entered:
				case <-time.After(testHangTimeout):
					t.Fatal("timed out waiting for CompareCommits to start")
				}
				tc.mutate(t, env, seg, intentID, unknownAt)
				releaseCompare()
				select {
				case err := <-tickDone:
					if err != nil {
						t.Fatalf("TickNow: %v", err)
					}
				case <-time.After(testHangTimeout):
					t.Fatal("timed out waiting for TickNow")
				}
				if events := env.events(t, "main"); len(events) != 0 {
					t.Errorf("events = %+v, want none after dependency changed", events)
				}
				if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
					t.Errorf("segment = state %q ended %v, want still passed", got.State, got.Ended)
				}
				if pending := pendingLandActions(t, env); len(pending) != 1 {
					t.Errorf("pending land actions = %+v, want one", pending)
				}
				if updated := env.loadTarget(t, "main"); updated.TargetHead != "base-0" || updated.ObservedAt == nil || !updated.ObservedAt.Equal(env.now) {
					t.Errorf("target = %+v, want no write beyond seeded dependency", updated)
				}
			})
		}
	})
}

func TestTickObservedAtKeepsLaterLandingValue(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "head-1")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-10*time.Second))
	var advanceOnce sync.Once
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch == "main" {
			advanceOnce.Do(func() { env.clk.Advance(10 * time.Second) })
		}
		return "", nil, false
	})
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	landedAt := env.now.Add(10 * time.Second)
	if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil || !got.Ended.Equal(landedAt) {
		t.Errorf("segment = state %q ended %v, want landed at %v", got.State, got.Ended, landedAt)
	}
	target := env.loadTarget(t, "main")
	if target.ObservedAt == nil || !target.ObservedAt.Equal(landedAt) {
		t.Errorf("target observed_at = %v, want landing commit time %v", target.ObservedAt, landedAt)
	}
	if !target.Updated.Equal(landedAt) {
		t.Errorf("target updated = %v, want %v", target.Updated, landedAt)
	}
	events := env.events(t, "main")
	if len(events) != 1 || events[0].Type != "segment_landed" || !events[0].At.Equal(landedAt) {
		t.Errorf("events = %+v, want one segment_landed at %v", events, landedAt)
	}
	env.waitIdle(t)
}

func TestTickFailureTimeoutUsesReadStartTime(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "failed", "segment", nil, env.now.Add(-time.Hour))
	failedAt := env.now.Add(-env.cfg.FailureTimeout + time.Second)
	row := env.loadSegment(t, seg.ID)
	row.FailedAt = &failedAt
	if err := env.st.updateSegment(env.db, row); err != nil {
		t.Fatalf("updating failed_at: %v", err)
	}
	var advanceOnce sync.Once
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch != "main" {
			advanceOnce.Do(func() { env.clk.Advance(2 * time.Second) })
		}
		return "", nil, false
	})
	env.svc.tickExtension = &pipelineDeps{
		svc: env.svc, arb: env.arb, act: env.act, repoRoot: env.svc.repoRoot, failureTimeout: env.cfg.FailureTimeout,
	}
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	if got := env.loadSegment(t, seg.ID); got.State != "failed" || got.Ended != nil {
		t.Errorf("segment = state %q ended %v, want still failed this round", got.State, got.Ended)
	}
	if events := env.events(t, "main"); len(events) != 0 {
		t.Errorf("events = %+v, want none this round", events)
	}
	target := env.loadTarget(t, "main")
	if target.ObservedAt == nil || !target.ObservedAt.Equal(env.now) {
		t.Errorf("target observed_at = %v, want read start %v", target.ObservedAt, env.now)
	}
	if !target.Updated.Equal(env.now.Add(2 * time.Second)) {
		t.Errorf("target updated = %v, want commit time %v", target.Updated, env.now.Add(2*time.Second))
	}
}

func TestTickJudgmentTimeoutStopsWithinWait(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.svc.judgmentTimeout = 20 * time.Millisecond
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", nil)
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	seedUnknownLandIntent(t, env, seg, env.now.Add(-10*time.Second))
	env.gh.setBranch("main", "other-head")
	env.gh.setCompareFn(func(b, h string) (github.CommitRelation, error) {
		time.Sleep(100 * time.Millisecond)
		return github.CommitDiverged, nil
	})
	started := time.Now()
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Errorf("tick took %v, want bounded by short judgment timeout", elapsed)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" {
		t.Errorf("segment = %q, want passed", got.State)
	}
	if events := env.events(t, "main"); len(events) != 0 {
		t.Errorf("events = %+v, want none", events)
	}
	if pending := pendingLandActions(t, env); len(pending) != 1 {
		t.Errorf("pending = %+v, want one", pending)
	}
}

func TestTickEndOfRoundFinishesStaleLandIntents(t *testing.T) {
	t.Run("intent for later segment fails segment-ended", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
		seg1 := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now)
		staleID := seedUnknownLandIntent(t, env, seg2, env.now.Add(-10*time.Second))
		env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
			return &github.Error{Kind: github.GitHub, Status: 502, Message: "lost", MayHaveSucceeded: true}
		})
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		row := env.loadActionRow(t, staleID)
		if row.Status != string(actionFailed) {
			t.Fatalf("stale intent status = %q, want failed", row.Status)
		}
		if res := landingActionResult(t, row); res.ErrorKind != "segment-ended" {
			t.Errorf("stale result = %+v, want segment-ended", res)
		}
		if got := env.loadSegment(t, seg1.ID); got.State != "passed" {
			t.Errorf("seg1 = %q, want still pending after unknown push", got.State)
		}
		if pending := pendingLandActions(t, env); len(pending) != 1 {
			t.Errorf("pending actions = %+v, want first segment intent only", pending)
		}
	})

	t.Run("intent for landed segment finishes done", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		ended := env.now.Add(-time.Second)
		landedSeg := segmentRow{
			Repo:        env.repo,
			Target:      "main",
			Branch:      "train/main/old",
			Kind:        "segment",
			Base:        "base-0",
			Head:        "old-head",
			RequestedBy: "tester",
			State:       "landed",
			AcceptedAt:  env.now.Add(-time.Minute),
			Ended:       &ended,
		}
		if err := env.st.insertSegment(env.db, &landedSeg); err != nil {
			t.Fatalf("inserting landed segment: %v", err)
		}
		rawIntent, _ := json.Marshal(actionIntent{
			Kind: actionKindLand, Target: "main", SegmentID: landedSeg.ID,
			Branch: landedSeg.Branch, Base: landedSeg.Base, Head: landedSeg.Head, SHA: landedSeg.Head,
		})
		id, err := env.st.insertAction(env.db, actionRow{
			Repo: env.repo, Target: "main", Kind: actionKindLand,
			Intent: string(rawIntent), Status: string(actionPending), Created: env.now.Add(-time.Minute),
		})
		if err != nil {
			t.Fatalf("inserting stale action: %v", err)
		}
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		row := env.loadActionRow(t, id)
		if row.Status != string(actionDone) {
			t.Fatalf("landed stale intent status = %q, want done", row.Status)
		}
		if res := landingActionResult(t, row); res.HeadSHA != "old-head" {
			t.Errorf("result = %+v, want head_sha old-head", res)
		}
	})

	t.Run("unparseable pending land intent fails segment ended", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		id, err := env.st.insertAction(env.db, actionRow{
			Repo: env.repo, Target: "main", Kind: actionKindLand,
			Intent: "{not-json", Status: string(actionPending), Created: env.now.Add(-time.Minute),
		})
		if err != nil {
			t.Fatalf("inserting unparseable land action: %v", err)
		}
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		row := env.loadActionRow(t, id)
		if row.Status != string(actionFailed) {
			t.Fatalf("unparseable land intent status = %q, want failed", row.Status)
		}
		if res := landingActionResult(t, row); res.ErrorKind != "segment-ended" {
			t.Errorf("unparseable land result = %+v, want segment-ended", res)
		}
	})
}

func landingSegmentIDExtension(t *testing.T, ext map[string]any) int64 {
	t.Helper()
	value, ok := ext["landing_segment_id"]
	if !ok {
		t.Fatalf("problem extensions = %v, want landing_segment_id", ext)
	}
	switch typed := value.(type) {
	case int64:
		return typed
	case int:
		return int64(typed)
	case float64:
		return int64(typed)
	case json.Number:
		parsed, err := typed.Int64()
		if err != nil {
			t.Fatalf("landing_segment_id = %v: %v", typed, err)
		}
		return parsed
	default:
		t.Fatalf("landing_segment_id = %#v, want integer", value)
		return 0
	}
}

func requireLandingUnknownError(t *testing.T, err error, wantSegmentID int64) *problem.Error {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil, want 409 landing result is unknown")
	}
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("error = %v, want *problem.Error", err)
	}
	if perr.Type != "urn:merge-train:invalid-state" || perr.Status != 409 {
		t.Errorf("problem = %s/%d, want invalid-state/409", perr.Type, perr.Status)
	}
	if perr.Title != "landing result is unknown" {
		t.Errorf("title = %q, want landing result is unknown", perr.Title)
	}
	if got := landingSegmentIDExtension(t, map[string]any(perr.Ext)); got != wantSegmentID {
		t.Errorf("landing_segment_id = %d, want %d", got, wantSegmentID)
	}
	return perr
}

func requireLandingUnknownProblem(t *testing.T, err error, wantSegmentID int64) {
	t.Helper()
	perr := requireLandingUnknownError(t, err, wantSegmentID)
	wantDetail := "the landing of segment " + strconv.FormatInt(wantSegmentID, 10) +
		" may already have been pushed and its result is not known; the segment was not cancelled. " +
		"Call train.sync to have the landing checked, then repeat the request. " +
		"Or call train.pause first, so that it is not pushed again; its result is then known after about 45 seconds."
	if perr.Detail != wantDetail {
		t.Errorf("detail = %q, want %q", perr.Detail, wantDetail)
	}
}

func requireUrgentLandingUnknownProblem(t *testing.T, err error, wantSegmentID int64) {
	t.Helper()
	perr := requireLandingUnknownError(t, err, wantSegmentID)
	wantDetail := "the landing of segment " + strconv.FormatInt(wantSegmentID, 10) +
		" may already have been pushed and its result is not known; the submission was not accepted. " +
		"Call train.sync to have the landing checked, then repeat the request. " +
		"To void the segment instead, call train.pause, wait about 45 seconds and call train.sync, cancel the segment, call train.resume, then submit again."
	if perr.Detail != wantDetail {
		t.Errorf("detail = %q, want %q", perr.Detail, wantDetail)
	}
}

func requireCancelRefusedUnknown(t *testing.T, env *landingTestEnv, segID int64) {
	t.Helper()
	_, err := env.svc.Cancel(context.Background(), CancelRequest{ID: segID, Reason: "stop", RequestedBy: "tester"})
	requireLandingUnknownProblem(t, err, segID)
	if got := env.loadSegment(t, segID); got.State != "passed" || got.Ended != nil {
		t.Errorf("segment after refused cancel = state %q ended %v, want passed", got.State, got.Ended)
	}
}

func requireCancelSucceeds(t *testing.T, env *landingTestEnv, segID int64) {
	t.Helper()
	resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: segID, Reason: "stop", RequestedBy: "tester"})
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	found := false
	for _, id := range resp.VoidedSegments {
		if id == segID {
			found = true
		}
	}
	if !found {
		t.Errorf("voided segments = %v, want %d included", resp.VoidedSegments, segID)
	}
	if got := env.loadSegment(t, segID); got.State != "voided" || got.Ended == nil {
		t.Errorf("segment after cancel = state %q ended %v, want voided", got.State, got.Ended)
	}
}

func TestTickVoidEndsPendingLandIntent(t *testing.T) {
	t.Run("target branch missing ends unknown landing intent", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", nil)
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actionID := seedUnknownLandIntent(t, env, seg, env.now.Add(-10*time.Second))
		env.gh.removeBranch("main")
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		if got := env.loadSegment(t, seg.ID); got.State != "voided" || got.Ended == nil {
			t.Errorf("segment = state %q ended %v, want voided", got.State, got.Ended)
		}
		row := env.loadActionRow(t, actionID)
		if row.Status != string(actionFailed) {
			t.Fatalf("land intent status = %q, want failed", row.Status)
		}
		if res := landingActionResult(t, row); res.ErrorKind != "segment-ended" {
			t.Errorf("land intent result = %+v, want segment-ended", res)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 0 {
			t.Errorf("UpdateRef attempts = %+v, want none", attempts)
		}
	})

	t.Run("legacy pending intent for voided segment ends and later segment proceeds", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "head-1")
		env.seedTarget(t, "main", "head-1", func(row *targetRow) { row.NextBase = "head-2" })
		ended := env.now.Add(-time.Minute)
		seg1 := segmentRow{
			Repo: env.repo, Target: "main", Branch: "train/main/1", Kind: "segment",
			Base: "base-0", Head: "head-1", RequestedBy: "tester", State: "voided", AcceptedAt: env.now.Add(-2 * time.Minute), Ended: &ended,
		}
		if err := env.st.insertSegment(env.db, &seg1); err != nil {
			t.Fatalf("inserting voided segment: %v", err)
		}
		env.gh.setBranch(seg1.Branch, seg1.Head)
		seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now.Add(-30*time.Second))
		oldID := seedUnknownLandIntent(t, env, seg1, env.now.Add(-10*time.Second))
		requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
		env.waitIdle(t)
		row := env.loadActionRow(t, oldID)
		if row.Status != string(actionFailed) {
			t.Fatalf("old land intent status = %q, want failed", row.Status)
		}
		if res := landingActionResult(t, row); res.ErrorKind != "segment-ended" {
			t.Errorf("old land intent result = %+v, want segment-ended", res)
		}
		if got := env.loadSegment(t, seg2.ID); got.State != "landed" || got.Ended == nil {
			t.Errorf("later segment = state %q ended %v, want landed", got.State, got.Ended)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].SHA != "head-2" {
			t.Errorf("UpdateRef attempts = %+v, want one head-2", attempts)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" || events[0].SegmentID != seg2.ID {
			t.Errorf("events = %+v, want one segment_landed for seg2", events)
		}
	})

	t.Run("restart with pending land verifies and pushes at most once", func(t *testing.T) {
		env := newLandingTestEnv(t, nil)
		env.gh.setBranch("main", "base-0")
		env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
		seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
		actionID := landingEnqueueLandAction(t, env, seg)
		if err := env.svc.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		env.waitIdle(t)
		if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
			t.Errorf("segment after restart = state %q ended %v, want landed", got.State, got.Ended)
		}
		if attempts := env.gh.updateRefAttempts(); len(attempts) != 1 || attempts[0].Branch != "main" || attempts[0].SHA != "head-1" {
			t.Errorf("UpdateRef attempts after restart = %+v, want exactly one main->head-1", attempts)
		}
		row := env.loadActionRow(t, actionID)
		if row.Status != string(actionDone) {
			t.Errorf("land intent status after restart = %q, want done", row.Status)
		}
		events := env.events(t, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" {
			t.Errorf("events after restart = %+v, want one segment_landed", events)
		}
	})
}

func TestUnknownLandingCancelQueuedDuringPushReturns409(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	actor := env.actor(t, "main")

	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once
	var releaseOnce sync.Once
	releasePush := func() { releaseOnce.Do(func() { close(release) }) }
	defer releasePush()
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		env.gh.setBranch("main", seg.Head)
		enterOnce.Do(func() { close(entered) })
		<-release
		return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
	})

	tickDone := make(chan error, 1)
	go func() { tickDone <- env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-entered:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for UpdateRef to start")
	}

	type cancelResult struct {
		resp CancelResponse
		err  error
	}
	cancelDone := make(chan cancelResult, 1)
	go func() {
		resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop", RequestedBy: "tester"})
		cancelDone <- cancelResult{resp: resp, err: err}
	}()
	waitForActorPending(t, actor, 2)
	releasePush()

	var result cancelResult
	select {
	case result = <-cancelDone:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for queued Cancel")
	}
	requireLandingUnknownProblem(t, result.err, seg.ID)
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Fatalf("segment after refused cancel = state %q ended %v, want passed", got.State, got.Ended)
	}
	if events := env.events(t, "main"); len(events) != 0 {
		t.Fatalf("events after refused cancel = %+v, want none", events)
	}
	select {
	case err := <-tickDone:
		if err != nil {
			t.Fatalf("TickNow during push: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for first TickNow")
	}

	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	env.waitIdle(t)
	if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
		t.Errorf("segment after verification = state %q ended %v, want landed", got.State, got.Ended)
	}
	events := env.events(t, "main")
	landed := 0
	for _, event := range events {
		switch event.Type {
		case "segment_landed":
			landed++
		case "segment_voided", "target_changed_externally":
			t.Errorf("unexpected %s event: %+v", event.Type, event)
		}
	}
	if landed != 1 || len(events) != 1 {
		t.Errorf("events = %+v, want exactly one segment_landed", events)
	}
	if lands := landActions(t, env); len(lands) != 1 || lands[0].Status != string(actionDone) {
		t.Errorf("land actions = %+v, want one done", lands)
	}
}

func TestUnknownLandingSyncDisconnectThenCancelReturns409(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	actor := env.actor(t, "main")

	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once
	var releaseOnce sync.Once
	releasePush := func() { releaseOnce.Do(func() { close(release) }) }
	defer releasePush()
	var callCtxMu sync.Mutex
	var pushCtx context.Context
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		callCtxMu.Lock()
		pushCtx = ctx
		callCtxMu.Unlock()
		env.gh.setBranch("main", seg.Head)
		enterOnce.Do(func() { close(entered) })
		<-release
		return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	syncDone := make(chan error, 1)
	go func() {
		_, err := env.svc.Sync(ctx, SyncRequest{Target: "main"})
		syncDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for UpdateRef to start")
	}
	cancel()
	select {
	case err := <-syncDone:
		if err == nil {
			t.Fatal("Sync error = nil, want context problem after caller disconnect")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Sync to return after caller disconnect")
	}
	callCtxMu.Lock()
	gotPushCtx := pushCtx
	callCtxMu.Unlock()
	if gotPushCtx == nil {
		t.Fatal("UpdateRef was not started")
	}
	if err := gotPushCtx.Err(); err != nil {
		t.Errorf("UpdateRef context error after caller disconnect = %v, want nil", err)
	}

	type cancelResult struct {
		resp CancelResponse
		err  error
	}
	cancelDone := make(chan cancelResult, 1)
	go func() {
		resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "stop", RequestedBy: "tester"})
		cancelDone <- cancelResult{resp: resp, err: err}
	}()
	waitForActorPending(t, actor, 2)
	releasePush()

	var result cancelResult
	select {
	case result = <-cancelDone:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for queued Cancel")
	}
	requireLandingUnknownProblem(t, result.err, seg.ID)
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Fatalf("segment after refused cancel = state %q ended %v, want passed", got.State, got.Ended)
	}

	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	env.waitIdle(t)
	if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
		t.Errorf("segment after verification = state %q ended %v, want landed", got.State, got.Ended)
	}
	events := env.events(t, "main")
	landed := 0
	for _, event := range events {
		switch event.Type {
		case "segment_landed":
			landed++
		case "segment_voided", "target_changed_externally":
			t.Errorf("unexpected %s event: %+v", event.Type, event)
		}
	}
	if landed != 1 || len(events) != 1 {
		t.Errorf("events = %+v, want exactly one segment_landed", events)
	}
	if lands := landActions(t, env); len(lands) != 1 || lands[0].Status != string(actionDone) {
		t.Errorf("land actions = %+v, want one done", lands)
	}
}

// TestUnknownLandingSyncServiceCancelDuringPush checks canceling the service context cancels the landing push context, leaves the unknown landing intent pending, and makes Sync return 500 with one service-stop INFO log.
func TestUnknownLandingSyncServiceCancelDuringPush(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	capture := &captureLogHandler{}
	env.svc.logger = slog.New(capture)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)

	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once
	var releaseOnce sync.Once
	releasePush := func() { releaseOnce.Do(func() { close(release) }) }
	defer releasePush()
	var callCtxMu sync.Mutex
	var pushCtx context.Context
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		callCtxMu.Lock()
		pushCtx = ctx
		callCtxMu.Unlock()
		enterOnce.Do(func() { close(entered) })
		select {
		case <-ctx.Done():
			return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
		case <-release:
			return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
		}
	})

	syncDone := make(chan error, 1)
	go func() {
		_, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		syncDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for UpdateRef to start")
	}
	env.svc.workCancel()
	callCtxMu.Lock()
	gotPushCtx := pushCtx
	callCtxMu.Unlock()
	if gotPushCtx == nil {
		t.Fatal("UpdateRef was not started")
	}
	select {
	case <-gotPushCtx.Done():
	case <-time.After(testHangTimeout):
		t.Fatal("UpdateRef context was not canceled by service context cancel")
	}
	select {
	case err := <-syncDone:
		if err == nil {
			t.Fatal("Sync error = nil, want service stop 500")
		}
		if _, status, _ := problemCode(t, err); status != http.StatusInternalServerError {
			t.Errorf("Sync status = %d, want 500", status)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Sync to return after service context cancel")
	}
	releasePush()
	env.waitIdle(t)
	records := waitForLogRecords(t, capture, "train sync interrupted by service stop", 1)
	if len(records) != 1 || records[0].level != slog.LevelInfo {
		t.Fatalf("service stop log records = %+v, want one INFO", records)
	}
	for _, rec := range capture.snapshot() {
		if rec.level == slog.LevelError {
			t.Errorf("unexpected ERROR log after service context cancel: %+v", rec)
		}
	}
	if got := env.loadSegment(t, seg.ID); got.State != "passed" || got.Ended != nil {
		t.Errorf("segment after service context cancel = state %q ended %v, want passed", got.State, got.Ended)
	}
	pending := pendingLandActions(t, env)
	if len(pending) != 1 {
		t.Fatalf("land actions after service context cancel = %+v, want one pending", landActions(t, env))
	}
	if res := landingActionResult(t, pending[0]); res.UnknownAt == nil {
		t.Errorf("pending result = %+v, want unknown_at", res)
	}
}

func TestRestartReconcileThenTickRecordsLandedThenExternal(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	later := segmentRow{
		Repo: env.repo, Target: "main", Branch: "train/main/2", Kind: "segment",
		Base: "head-1", Head: "head-2", RequestedBy: "tester", State: "passed", AcceptedAt: env.now.Add(-30 * time.Second),
	}
	if err := env.st.insertSegment(env.db, &later); err != nil {
		t.Fatalf("inserting later segment: %v", err)
	}
	env.gh.setBranch(later.Branch, later.Head)
	actionID := seedUnknownLandIntent(t, env, seg, env.now.Add(-10*time.Second))
	env.gh.setBranch("main", "external")
	env.gh.setCompareFn(func(base, head string) (github.CommitRelation, error) {
		if base == "head-1" && head == "external" {
			return github.CommitAhead, nil
		}
		return github.CommitDiverged, nil
	})
	if err := env.act.ReconcilePending(context.Background()); err != nil {
		t.Fatalf("ReconcilePending: %v", err)
	}
	if row := env.loadActionRow(t, actionID); row.Status != string(actionPending) {
		t.Fatalf("land intent status after reconcile = %q, want pending", row.Status)
	}
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	env.waitIdle(t)
	events := env.events(t, "main")
	wantTypes := []string{"segment_landed", "segment_voided", "target_changed_externally"}
	if len(events) != len(wantTypes) {
		t.Fatalf("events = %+v, want %v", events, wantTypes)
	}
	for i, want := range wantTypes {
		if events[i].Type != want {
			t.Errorf("event %d = %+v, want %s", i, events[i], want)
		}
	}
	if events[1].SegmentID != later.ID {
		t.Errorf("voided segment = %d, want later segment %d", events[1].SegmentID, later.ID)
	}
	if got := env.loadSegment(t, seg.ID); got.State != "landed" {
		t.Errorf("landed segment = %q, want landed", got.State)
	}
	if got := env.loadSegment(t, later.ID); got.State != "voided" {
		t.Errorf("later segment = %q, want voided", got.State)
	}
	if row := env.loadActionRow(t, actionID); row.Status != string(actionDone) {
		t.Errorf("land intent status = %q, want done", row.Status)
	}
}
