package train

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func pauseTestTargetRow(t *testing.T, env *actorTestEnv, target string) targetRow {
	t.Helper()
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, target)
	if err != nil {
		t.Fatalf("loading target %s: %v", target, err)
	}
	if !found {
		t.Fatalf("target %s not found", target)
	}
	return row
}

func pauseTestSeedTarget(t *testing.T, env *actorTestEnv, target string, mutate func(*targetRow)) targetRow {
	t.Helper()
	head := "head-" + strings.ReplaceAll(target, "/", "-")
	row := targetRow{
		Repo:           env.repo,
		Target:         target,
		TargetHead:     head,
		NextBase:       head,
		LastLandedHead: head,
		Updated:        env.now,
	}
	if mutate != nil {
		mutate(&row)
	}
	if err := env.svc.store.createTarget(env.db, row); err != nil {
		t.Fatalf("creating target %s: %v", target, err)
	}
	return pauseTestTargetRow(t, env, target)
}

func pauseTestSetBaseline(t *testing.T, env *actorTestEnv, target, head string, observedAt time.Time) {
	t.Helper()
	row := pauseTestTargetRow(t, env, target)
	row.TargetHead = head
	row.NextBase = head
	row.LastLandedHead = head
	row.ObservedAt = supportTimePtr(observedAt)
	if err := env.svc.store.updateTarget(env.db, row); err != nil {
		t.Fatalf("setting baseline for %s: %v", target, err)
	}
}

func pauseTestActor(t *testing.T, env *actorTestEnv, target string) *targetActor {
	t.Helper()
	actor, ok := env.svc.actorByTarget(target)
	if !ok || actor == nil {
		t.Fatalf("actor for %s is not running", target)
	}
	return actor
}

func pauseTestSeedSegment(t *testing.T, env *actorTestEnv, target, branch, head, state string, checkPR *int) segmentRow {
	t.Helper()
	row := segmentRow{
		Repo:        env.repo,
		Target:      target,
		Branch:      branch,
		Kind:        "segment",
		Base:        "base-" + branch,
		Head:        head,
		RequestedBy: "tester",
		State:       state,
		CheckPR:     checkPR,
		AcceptedAt:  env.now,
	}
	if err := env.svc.store.insertSegment(env.db, &row); err != nil {
		t.Fatalf("inserting segment %s: %v", branch, err)
	}
	return row
}

func pauseTestSeedRun(t *testing.T, env *actorTestEnv, segmentID, runID int64) {
	t.Helper()
	started := env.now
	row := runRow{
		SegmentID:   segmentID,
		GitHubRunID: runID,
		RunAttempt:  1,
		URL:         "https://example.test/runs",
		Started:     &started,
	}
	supportInsertRun(t, env.db, env.svc.store, &row)
}

func pauseTestEvents(t *testing.T, env *actorTestEnv, target string) []Event {
	t.Helper()
	events, err := env.svc.store.eventsAfter(env.db, env.repo, target, 0, 0, 0)
	if err != nil {
		t.Fatalf("reading events for %s: %v", target, err)
	}
	return events
}

func pauseTestPayloads(t *testing.T, env *actorTestEnv, target string) []map[string]any {
	t.Helper()
	var rows []eventRow
	if err := env.db.Table("events").Where("repo = ? AND target = ?", env.repo, target).Order("id ASC").Find(&rows).Error; err != nil {
		t.Fatalf("reading event rows for %s: %v", target, err)
	}
	payloads := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		var payload map[string]any
		if err := json.Unmarshal([]byte(row.Payload), &payload); err != nil {
			t.Fatalf("decoding payload for event %d: %v", row.ID, err)
		}
		payloads = append(payloads, payload)
	}
	return payloads
}

func pauseTestActions(t *testing.T, env *actorTestEnv, target string) []actionRow {
	t.Helper()
	var rows []actionRow
	if err := env.db.Table("actions").Where("repo = ? AND target = ?", env.repo, target).Order("id ASC").Find(&rows).Error; err != nil {
		t.Fatalf("reading actions for %s: %v", target, err)
	}
	return rows
}

// TestPauseValidationAndTargetErrors checks pause request validation and target lookup failures without state changes.
func TestPauseValidationAndTargetErrors(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-main")
		gh.setBranch("integ/valid", "head-valid")
	})
	env.start(t)
	ctx := context.Background()

	invalidAt := env.now.Add(-time.Minute)
	pauseTestSeedTarget(t, env, "integ/invalid", func(row *targetRow) {
		row.InvalidAt = &invalidAt
	})
	pauseTestSeedTarget(t, env, "integ/valid", nil)
	segment := pauseTestSeedSegment(t, env, "main", "train/main/validation", "head-validation", "accepted", nil)
	openBefore, err := env.svc.store.openSegments(env.db, env.repo, "main")
	if err != nil {
		t.Fatalf("reading open segments: %v", err)
	}
	mainBefore := pauseTestTargetRow(t, env, "main")

	longASCII := strings.Repeat("a", 1025)
	longMultibyte := strings.Repeat("界", 342)
	cases := []struct {
		name       string
		req        PauseRequest
		wantCode   string
		wantStatus int
		targetExt  bool
	}{
		{
			name:       "disallowed target",
			req:        PauseRequest{Target: "feature/x", Reason: "r", RequestedBy: "op"},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
			targetExt:  true,
		},
		{
			name:       "unregistered target",
			req:        PauseRequest{Target: "integ/unknown", Reason: "r", RequestedBy: "op"},
			wantCode:   "urn:merge-train:not-found",
			wantStatus: 404,
		},
		{
			name:       "invalid target",
			req:        PauseRequest{Target: "integ/invalid", Reason: "r", RequestedBy: "op"},
			wantCode:   "urn:merge-train:not-found",
			wantStatus: 404,
		},
		{
			name:       "missing requested_by",
			req:        PauseRequest{Target: "main", Reason: "r"},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
		},
		{
			name:       "blank requested_by",
			req:        PauseRequest{Target: "main", Reason: "r", RequestedBy: "   "},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
		},
		{
			name:       "reason over 1024 bytes",
			req:        PauseRequest{Target: "main", Reason: longASCII, RequestedBy: "op"},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
		},
		{
			name:       "multibyte reason over 1024 bytes",
			req:        PauseRequest{Target: "main", Reason: longMultibyte, RequestedBy: "op"},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := env.svc.Pause(ctx, tc.req)
			if err == nil {
				t.Fatal("Pause succeeded, want problem error")
			}
			code, status, ext := problemCode(t, err)
			if code != tc.wantCode || status != tc.wantStatus {
				t.Errorf("Pause problem = %s/%d, want %s/%d", code, status, tc.wantCode, tc.wantStatus)
			}
			if tc.targetExt {
				if ext["target"] != tc.req.Target {
					t.Errorf("target extension = %#v, want %q", ext["target"], tc.req.Target)
				}
				allowed, ok := ext["allowed_targets"].([]string)
				if !ok || !reflect.DeepEqual(allowed, env.cfg.AllowedTargets) {
					t.Errorf("allowed_targets extension = %#v, want %#v", ext["allowed_targets"], env.cfg.AllowedTargets)
				}
			}
		})
	}

	mainAfter := pauseTestTargetRow(t, env, "main")
	if mainAfter.Paused || mainAfter.PausedSince != nil || mainAfter.PausedReason != "" {
		t.Errorf("failed pause validation changed pause fields: %+v", mainAfter)
	}
	if !mainAfter.Updated.Equal(mainBefore.Updated) {
		t.Errorf("failed pause validation changed updated: %v, want %v", mainAfter.Updated, mainBefore.Updated)
	}
	if events := pauseTestEvents(t, env, "main"); len(events) != 0 {
		t.Errorf("failed pause validation appended events: %+v", events)
	}
	openAfter, err := env.svc.store.openSegments(env.db, env.repo, "main")
	if err != nil {
		t.Fatalf("reading open segments after failures: %v", err)
	}
	if !reflect.DeepEqual(openAfter, openBefore) || len(openAfter) != 1 || openAfter[0].ID != segment.ID {
		t.Errorf("open segments changed after failures: %+v, want %+v", openAfter, openBefore)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls = %d, want 0", calls)
	}

	reasonAtLimit := strings.Repeat("a", 1024)
	resp, err := env.svc.Pause(ctx, PauseRequest{Target: "main", Reason: reasonAtLimit, RequestedBy: "op-limit"})
	if err != nil {
		t.Fatalf("Pause with 1024-byte reason: %v", err)
	}
	if resp.State != "paused" || !resp.Since.Equal(env.now) || resp.Reason != reasonAtLimit {
		t.Errorf("Pause at limit response = %+v", resp)
	}
	if events := pauseTestEvents(t, env, "main"); len(events) != 1 {
		t.Errorf("events for main = %d, want 1", len(events))
	}

	emptyResp, err := env.svc.Pause(ctx, PauseRequest{Target: "integ/valid", Reason: "", RequestedBy: "op-empty"})
	if err != nil {
		t.Fatalf("Pause with empty reason: %v", err)
	}
	if emptyResp.State != "paused" || !emptyResp.Since.Equal(env.now) || emptyResp.Reason != "" {
		t.Errorf("Pause with empty reason response = %+v", emptyResp)
	}
	if events := pauseTestEvents(t, env, "integ/valid"); len(events) != 1 {
		t.Errorf("events for integ/valid = %d, want 1", len(events))
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls after valid pauses = %d, want 0", calls)
	}
}

// TestPauseFirstWritesStateAndEventWithoutTouchingSegments checks the first pause records target fields and one event while leaving segments and actions unchanged.
func TestPauseFirstWritesStateAndEventWithoutTouchingSegments(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-main")
	})
	env.start(t)
	ctx := context.Background()
	observedAt := env.now.Add(-30 * time.Minute)
	pauseTestSetBaseline(t, env, "main", "head-0", observedAt)

	checkPR := 101
	segmentA := pauseTestSeedSegment(t, env, "main", "train/main/a", "head-a", "accepted", nil)
	segmentB := pauseTestSeedSegment(t, env, "main", "train/main/b", "head-b", "checking", &checkPR)
	pauseTestSeedRun(t, env, segmentB.ID, 9001)
	pauseTestSeedSegment(t, env, "main", "train/main/c", "head-c", "passed", nil)
	pauseTestSeedSegment(t, env, "main", "train/main/d", "head-d", "failed", nil)

	openBefore, err := env.svc.store.openSegments(env.db, env.repo, "main")
	if err != nil {
		t.Fatalf("reading open segments before pause: %v", err)
	}
	if len(openBefore) != 4 {
		t.Fatalf("seeded open segments = %d, want 4", len(openBefore))
	}
	rowBefore := pauseTestTargetRow(t, env, "main")
	actor := pauseTestActor(t, env, "main")
	watcher := newTestWatcher(10)
	if _, ok := actor.subscribeWatch(ctx, watcher); !ok {
		t.Fatal("subscribeWatch returned false")
	}

	resp, err := env.svc.Pause(ctx, PauseRequest{Target: "main", Reason: "GitHub incident", RequestedBy: "operator/one"})
	if err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if resp.State != "paused" || !resp.Since.Equal(env.now) || resp.Reason != "GitHub incident" {
		t.Errorf("Pause response = %+v", resp)
	}

	rowAfter := pauseTestTargetRow(t, env, "main")
	if !rowAfter.Paused || rowAfter.PausedSince == nil || !rowAfter.PausedSince.Equal(env.now) || rowAfter.PausedReason != "GitHub incident" {
		t.Errorf("paused fields = paused:%v since:%v reason:%q", rowAfter.Paused, rowAfter.PausedSince, rowAfter.PausedReason)
	}
	if !rowAfter.Updated.Equal(env.now) {
		t.Errorf("Updated = %v, want %v", rowAfter.Updated, env.now)
	}
	if rowAfter.TargetHead != rowBefore.TargetHead || rowAfter.NextBase != rowBefore.NextBase || rowAfter.LastLandedHead != rowBefore.LastLandedHead {
		t.Errorf("pause changed heads: after=%+v before=%+v", rowAfter, rowBefore)
	}
	if rowAfter.ObservedAt == nil || !rowAfter.ObservedAt.Equal(observedAt) {
		t.Errorf("ObservedAt = %v, want %v", rowAfter.ObservedAt, observedAt)
	}
	if rowAfter.BrokenAt != nil || rowAfter.BrokenHead != "" || rowAfter.BrokenDetail != "" || rowAfter.FixSegmentID != nil {
		t.Errorf("pause changed breakage fields: %+v", rowAfter)
	}

	events := pauseTestEvents(t, env, "main")
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1: %+v", len(events), events)
	}
	event := events[0]
	if event.Type != "target_paused" || event.Target != "main" || !event.At.Equal(env.now) || event.SchemaVersion != 1 {
		t.Errorf("paused event = %+v", event)
	}
	if event.Since.IsZero() || !event.Since.Equal(env.now) || event.Reason != "GitHub incident" || event.RequestedBy != "operator/one" {
		t.Errorf("paused event payload fields = %+v", event)
	}
	if rowAfter.LastCursor != event.ID {
		t.Errorf("last_cursor = %d, want event id %d", rowAfter.LastCursor, event.ID)
	}
	payloads := pauseTestPayloads(t, env, "main")
	if len(payloads) != 1 {
		t.Fatalf("stored event payloads = %d, want 1", len(payloads))
	}
	payload := payloads[0]
	if payload["target"] != "main" || payload["reason"] != "GitHub incident" || payload["requested_by"] != "operator/one" {
		t.Errorf("stored payload = %#v", payload)
	}
	if payload["since"] != env.now.Format(time.RFC3339) {
		t.Errorf("stored since = %#v, want %s", payload["since"], env.now.Format(time.RFC3339))
	}
	if payload["schema_version"] != float64(1) {
		t.Errorf("stored schema_version = %#v, want 1", payload["schema_version"])
	}

	openAfter, err := env.svc.store.openSegments(env.db, env.repo, "main")
	if err != nil {
		t.Fatalf("reading open segments after pause: %v", err)
	}
	if !reflect.DeepEqual(openAfter, openBefore) {
		t.Errorf("open segments changed by pause:\nafter  %+v\nbefore %+v", openAfter, openBefore)
	}
	if openAfter[0].ID != segmentA.ID || openAfter[1].ID != segmentB.ID {
		t.Errorf("segment ids changed: %+v", openAfter)
	}
	runs, err := env.svc.store.runsForSegment(env.db, segmentB.ID)
	if err != nil || len(runs) != 1 || runs[0].Ended != nil {
		t.Errorf("runs after pause = %+v, err=%v, want one running run", runs, err)
	}
	if actions := pauseTestActions(t, env, "main"); len(actions) != 0 {
		t.Errorf("pause wrote actions: %+v", actions)
	}
	if delivered := watcher.snapshot(); len(delivered) != 1 || delivered[0].ID != event.ID || delivered[0].Type != "target_paused" {
		t.Errorf("watcher events = %+v, want the paused event", delivered)
	}
	if watcher.isClosed() {
		t.Error("watcher closed by pause")
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls = %d, want 0", calls)
	}
}

// TestPauseAlreadyPausedIsIdempotent checks a repeated pause returns the existing pause without another event or state update.
func TestPauseAlreadyPausedIsIdempotent(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = 24 * time.Hour
		gh.setBranch("main", "head-main")
	})
	env.start(t)
	ctx := context.Background()
	actor := pauseTestActor(t, env, "main")
	watcher := newTestWatcher(10)
	if _, ok := actor.subscribeWatch(ctx, watcher); !ok {
		t.Fatal("subscribeWatch returned false")
	}

	first, err := env.svc.Pause(ctx, PauseRequest{Target: "main", Reason: "first reason", RequestedBy: "op-one"})
	if err != nil {
		t.Fatalf("first Pause: %v", err)
	}
	rowFirst := pauseTestTargetRow(t, env, "main")
	eventsFirst := pauseTestEvents(t, env, "main")
	if len(eventsFirst) != 1 {
		t.Fatalf("events after first pause = %d, want 1", len(eventsFirst))
	}

	env.clk.Advance(10 * time.Minute)
	second, err := env.svc.Pause(ctx, PauseRequest{Target: "main", Reason: "second reason", RequestedBy: "op-two"})
	if err != nil {
		t.Fatalf("second Pause: %v", err)
	}
	if second.State != "paused" || !second.Since.Equal(env.now) || second.Reason != "first reason" {
		t.Errorf("second Pause response = %+v, want existing pause %+v", second, first)
	}
	if !second.Since.Equal(first.Since) || second.Reason != first.Reason {
		t.Errorf("second Pause = %+v, want same since and reason as %+v", second, first)
	}

	rowSecond := pauseTestTargetRow(t, env, "main")
	if !rowSecond.Paused || rowSecond.PausedSince == nil || !rowSecond.PausedSince.Equal(*rowFirst.PausedSince) || rowSecond.PausedReason != "first reason" {
		t.Errorf("pause fields changed on repeat: %+v", rowSecond)
	}
	if !rowSecond.Updated.Equal(rowFirst.Updated) || rowSecond.LastCursor != rowFirst.LastCursor {
		t.Errorf("repeat pause changed updated=%v last_cursor=%d, want %v/%d", rowSecond.Updated, rowSecond.LastCursor, rowFirst.Updated, rowFirst.LastCursor)
	}
	eventsSecond := pauseTestEvents(t, env, "main")
	if len(eventsSecond) != 1 || !reflect.DeepEqual(eventsSecond, eventsFirst) {
		t.Errorf("events after repeat = %+v, want unchanged %+v", eventsSecond, eventsFirst)
	}
	if delivered := watcher.snapshot(); len(delivered) != 1 {
		t.Errorf("watcher received %d events after repeat pause, want 1", len(delivered))
	}
	if actions := pauseTestActions(t, env, "main"); len(actions) != 0 {
		t.Errorf("repeat pause wrote actions: %+v", actions)
	}
}

// TestPauseConcurrentCallsAppendSingleEvent checks concurrent pauses serialize and only the first appends an event.
func TestPauseConcurrentCallsAppendSingleEvent(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-main")
	})
	env.start(t)
	ctx := context.Background()

	const callers = 8
	responses := make([]PauseResponse, callers)
	errs := make([]error, callers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			responses[index], errs[index] = env.svc.Pause(ctx, PauseRequest{
				Target:      "main",
				Reason:      fmt.Sprintf("reason-%d", index),
				RequestedBy: fmt.Sprintf("op-%d", index),
			})
		}(i)
	}
	close(start)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent Pause calls did not finish")
	}

	winner := responses[0]
	if winner.State != "paused" || !winner.Since.Equal(env.now) {
		t.Fatalf("first response = %+v", winner)
	}
	for i, resp := range responses {
		if errs[i] != nil {
			t.Fatalf("Pause caller %d error: %v", i, errs[i])
		}
		if resp.State != "paused" || !resp.Since.Equal(winner.Since) || resp.Reason != winner.Reason {
			t.Errorf("caller %d response = %+v, want %+v", i, resp, winner)
		}
	}

	events := pauseTestEvents(t, env, "main")
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1: %+v", len(events), events)
	}
	if events[0].Reason != winner.Reason || !events[0].At.Equal(env.now) {
		t.Errorf("event = %+v, want winner reason %q", events[0], winner.Reason)
	}
	row := pauseTestTargetRow(t, env, "main")
	if !row.Paused || row.PausedReason != winner.Reason || row.PausedSince == nil || !row.PausedSince.Equal(env.now) {
		t.Errorf("target row = %+v, want paused with winner reason", row)
	}
	if row.LastCursor != events[0].ID {
		t.Errorf("last_cursor = %d, want %d", row.LastCursor, events[0].ID)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls = %d, want 0", calls)
	}
}

// TestResumeValidationAndTargetErrors checks resume request validation and target lookup failures without clearing a pause.
func TestResumeValidationAndTargetErrors(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-main")
	})
	env.start(t)
	ctx := context.Background()

	if _, err := env.svc.Pause(ctx, PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "op"}); err != nil {
		t.Fatalf("setup Pause: %v", err)
	}
	pauseTestSeedTarget(t, env, "integ/valid", func(row *targetRow) {
		since := env.now
		row.Paused = true
		row.PausedSince = &since
		row.PausedReason = "seed pause"
		row.Updated = env.now
	})
	invalidAt := env.now.Add(-time.Minute)
	pauseTestSeedTarget(t, env, "integ/invalid", func(row *targetRow) {
		since := env.now
		row.Paused = true
		row.PausedSince = &since
		row.PausedReason = "seed pause"
		row.InvalidAt = &invalidAt
	})
	mainBefore := pauseTestTargetRow(t, env, "main")
	eventsBefore := pauseTestEvents(t, env, "main")

	longASCII := strings.Repeat("a", 1025)
	longMultibyte := strings.Repeat("界", 342)
	cases := []struct {
		name       string
		req        ResumeRequest
		wantCode   string
		wantStatus int
		targetExt  bool
	}{
		{
			name:       "disallowed target",
			req:        ResumeRequest{Target: "feature/x", RequestedBy: "op"},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
			targetExt:  true,
		},
		{
			name:       "unregistered target",
			req:        ResumeRequest{Target: "integ/unknown", RequestedBy: "op"},
			wantCode:   "urn:merge-train:not-found",
			wantStatus: 404,
		},
		{
			name:       "invalid target",
			req:        ResumeRequest{Target: "integ/invalid", RequestedBy: "op"},
			wantCode:   "urn:merge-train:not-found",
			wantStatus: 404,
		},
		{
			name:       "missing requested_by",
			req:        ResumeRequest{Target: "main"},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
		},
		{
			name:       "blank requested_by",
			req:        ResumeRequest{Target: "main", RequestedBy: "  "},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
		},
		{
			name:       "reason over 1024 bytes",
			req:        ResumeRequest{Target: "main", Reason: longASCII, RequestedBy: "op"},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
		},
		{
			name:       "multibyte reason over 1024 bytes",
			req:        ResumeRequest{Target: "main", Reason: longMultibyte, RequestedBy: "op"},
			wantCode:   "urn:merge-train:invalid-request",
			wantStatus: 400,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := env.svc.Resume(ctx, tc.req)
			if err == nil {
				t.Fatal("Resume succeeded, want problem error")
			}
			code, status, ext := problemCode(t, err)
			if code != tc.wantCode || status != tc.wantStatus {
				t.Errorf("Resume problem = %s/%d, want %s/%d", code, status, tc.wantCode, tc.wantStatus)
			}
			if tc.targetExt {
				if ext["target"] != tc.req.Target {
					t.Errorf("target extension = %#v, want %q", ext["target"], tc.req.Target)
				}
				allowed, ok := ext["allowed_targets"].([]string)
				if !ok || !reflect.DeepEqual(allowed, env.cfg.AllowedTargets) {
					t.Errorf("allowed_targets extension = %#v, want %#v", ext["allowed_targets"], env.cfg.AllowedTargets)
				}
			}
		})
	}

	mainAfter := pauseTestTargetRow(t, env, "main")
	if !mainAfter.Paused || mainAfter.PausedSince == nil || !mainAfter.PausedSince.Equal(*mainBefore.PausedSince) || mainAfter.PausedReason != "maintenance" {
		t.Errorf("failed resume validation changed pause fields: %+v", mainAfter)
	}
	if !mainAfter.Updated.Equal(mainBefore.Updated) {
		t.Errorf("failed resume validation changed updated: %v, want %v", mainAfter.Updated, mainBefore.Updated)
	}
	if events := pauseTestEvents(t, env, "main"); !reflect.DeepEqual(events, eventsBefore) {
		t.Errorf("failed resume validation changed events: %+v, want %+v", events, eventsBefore)
	}
	if invalidRow := pauseTestTargetRow(t, env, "integ/invalid"); !invalidRow.Paused || invalidRow.PausedReason != "seed pause" {
		t.Errorf("failed resume on invalid target changed row: %+v", invalidRow)
	}

	emptyResp, err := env.svc.Resume(ctx, ResumeRequest{Target: "integ/valid", Reason: "", RequestedBy: "op-empty"})
	if err != nil {
		t.Fatalf("Resume with empty reason: %v", err)
	}
	if emptyResp.State != "running" {
		t.Errorf("Resume with empty reason state = %q, want running", emptyResp.State)
	}
	validRow := pauseTestTargetRow(t, env, "integ/valid")
	if validRow.Paused || validRow.PausedSince != nil || validRow.PausedReason != "" {
		t.Errorf("resume did not clear pause fields: %+v", validRow)
	}
	validEvents := pauseTestEvents(t, env, "integ/valid")
	if len(validEvents) != 1 || validEvents[0].Type != "target_resumed" || validEvents[0].RequestedBy != "op-empty" || !validEvents[0].Since.Equal(env.now) {
		t.Errorf("events for integ/valid = %+v", validEvents)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls = %d, want 0", calls)
	}
}

// TestResumeNotPausedInvalidState checks resuming an unpaused or broken-but-unpaused target returns invalid-state without changes.
func TestResumeNotPausedInvalidState(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-main")
	})
	env.start(t)
	ctx := context.Background()
	pauseTestSeedSegment(t, env, "main", "train/main/keep", "head-keep", "accepted", nil)
	openBefore, err := env.svc.store.openSegments(env.db, env.repo, "main")
	if err != nil {
		t.Fatalf("reading open segments: %v", err)
	}
	rowBefore := pauseTestTargetRow(t, env, "main")

	if _, err := env.svc.Resume(ctx, ResumeRequest{Target: "main", RequestedBy: "op"}); err == nil {
		t.Fatal("Resume on unpaused target succeeded")
	} else {
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:invalid-state" || status != 409 {
			t.Errorf("Resume unpaused problem = %s/%d, want invalid-state/409", code, status)
		}
	}

	brokenRow := rowBefore
	brokenAt := env.now.Add(-5 * time.Minute)
	brokenRow.BrokenAt = &brokenAt
	brokenRow.BrokenHead = "broken-head"
	brokenRow.BrokenDetail = "unit failed"
	brokenRow.Updated = env.now
	if err := env.svc.store.updateTarget(env.db, brokenRow); err != nil {
		t.Fatalf("seeding broken target: %v", err)
	}
	if _, err := env.svc.Resume(ctx, ResumeRequest{Target: "main", RequestedBy: "op"}); err == nil {
		t.Fatal("Resume on broken but unpaused target succeeded")
	} else {
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:invalid-state" || status != 409 {
			t.Errorf("Resume broken unpaused problem = %s/%d, want invalid-state/409", code, status)
		}
	}

	rowAfter := pauseTestTargetRow(t, env, "main")
	if rowAfter.Paused || rowAfter.BrokenAt == nil || !rowAfter.BrokenAt.Equal(brokenAt) || rowAfter.BrokenHead != "broken-head" || rowAfter.BrokenDetail != "unit failed" {
		t.Errorf("resume failed-state row = %+v", rowAfter)
	}
	if events := pauseTestEvents(t, env, "main"); len(events) != 0 {
		t.Errorf("failed resume appended events: %+v", events)
	}
	if actions := pauseTestActions(t, env, "main"); len(actions) != 0 {
		t.Errorf("failed resume wrote actions: %+v", actions)
	}
	openAfter, err := env.svc.store.openSegments(env.db, env.repo, "main")
	if err != nil {
		t.Fatalf("reading open segments after failure: %v", err)
	}
	if !reflect.DeepEqual(openAfter, openBefore) {
		t.Errorf("open segments changed by failed resume: %+v", openAfter)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls = %d, want 0", calls)
	}
}

// TestResumeClearsPauseAppendsEventAndReturnsRunning checks resume clears the pause, appends target_resumed with the original start time, and returns running.
func TestResumeClearsPauseAppendsEventAndReturnsRunning(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = 24 * time.Hour
		gh.setBranch("main", "head-main")
	})
	env.start(t)
	ctx := context.Background()
	observedAt := env.now.Add(-45 * time.Minute)
	pauseTestSetBaseline(t, env, "main", "head-0", observedAt)

	actor := pauseTestActor(t, env, "main")
	watcher := newTestWatcher(10)
	if _, ok := actor.subscribeWatch(ctx, watcher); !ok {
		t.Fatal("subscribeWatch returned false")
	}

	pausedAt := env.now
	if _, err := env.svc.Pause(ctx, PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "op-one"}); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	rowPaused := pauseTestTargetRow(t, env, "main")
	env.clk.Advance(5 * time.Minute)
	resumedAt := env.clk.Now().UTC()

	resp, err := env.svc.Resume(ctx, ResumeRequest{Target: "main", Reason: "fixed", RequestedBy: "op-two"})
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if resp.State != "running" {
		t.Errorf("Resume state = %q, want running", resp.State)
	}

	rowAfter := pauseTestTargetRow(t, env, "main")
	if rowAfter.Paused || rowAfter.PausedSince != nil || rowAfter.PausedReason != "" {
		t.Errorf("resume did not clear pause fields: %+v", rowAfter)
	}
	if !rowAfter.Updated.Equal(resumedAt) {
		t.Errorf("Updated = %v, want %v", rowAfter.Updated, resumedAt)
	}
	if rowAfter.TargetHead != rowPaused.TargetHead || rowAfter.NextBase != rowPaused.NextBase || rowAfter.LastLandedHead != rowPaused.LastLandedHead {
		t.Errorf("resume changed heads: after=%+v before=%+v", rowAfter, rowPaused)
	}
	if rowAfter.ObservedAt == nil || !rowAfter.ObservedAt.Equal(observedAt) {
		t.Errorf("ObservedAt = %v, want %v", rowAfter.ObservedAt, observedAt)
	}
	if rowAfter.BrokenAt != nil || rowAfter.BrokenHead != "" || rowAfter.FixSegmentID != nil {
		t.Errorf("resume changed breakage fields: %+v", rowAfter)
	}

	events := pauseTestEvents(t, env, "main")
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2: %+v", len(events), events)
	}
	if events[0].Type != "target_paused" || !events[0].At.Equal(pausedAt) {
		t.Errorf("first event = %+v, want target_paused at pause time", events[0])
	}
	resumed := events[1]
	if resumed.Type != "target_resumed" || resumed.Target != "main" || !resumed.At.Equal(resumedAt) || resumed.SchemaVersion != 1 {
		t.Errorf("resumed event = %+v", resumed)
	}
	if resumed.ID <= events[0].ID || rowAfter.LastCursor != resumed.ID {
		t.Errorf("resumed event id = %d, first id = %d, last_cursor = %d", resumed.ID, events[0].ID, rowAfter.LastCursor)
	}
	if !resumed.Since.Equal(pausedAt) || resumed.Reason != "fixed" || resumed.RequestedBy != "op-two" {
		t.Errorf("resumed event payload fields = %+v, want since %v", resumed, pausedAt)
	}
	payloads := pauseTestPayloads(t, env, "main")
	if len(payloads) != 2 {
		t.Fatalf("stored payloads = %d, want 2", len(payloads))
	}
	resumedPayload := payloads[1]
	if resumedPayload["target"] != "main" || resumedPayload["since"] != pausedAt.Format(time.RFC3339) || resumedPayload["reason"] != "fixed" || resumedPayload["requested_by"] != "op-two" {
		t.Errorf("resumed stored payload = %#v", resumedPayload)
	}
	if resumedPayload["schema_version"] != float64(1) {
		t.Errorf("resumed stored schema_version = %#v, want 1", resumedPayload["schema_version"])
	}

	delivered := watcher.snapshot()
	if len(delivered) != 2 || delivered[0].Type != "target_paused" || delivered[1].Type != "target_resumed" || delivered[1].ID != resumed.ID {
		t.Errorf("watcher events = %+v, want paused then resumed", delivered)
	}
	if watcher.isClosed() {
		t.Error("watcher closed by resume")
	}
	if actions := pauseTestActions(t, env, "main"); len(actions) != 0 {
		t.Errorf("resume wrote actions: %+v", actions)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls = %d, want 0", calls)
	}

	if _, err := env.svc.Resume(ctx, ResumeRequest{Target: "main", Reason: "again", RequestedBy: "op-three"}); err == nil {
		t.Fatal("second Resume on running target succeeded")
	} else {
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:invalid-state" || status != 409 {
			t.Errorf("second Resume problem = %s/%d, want invalid-state/409", code, status)
		}
	}
	if eventsAfter := pauseTestEvents(t, env, "main"); len(eventsAfter) != 2 {
		t.Errorf("events after failed second resume = %d, want 2", len(eventsAfter))
	}
}

// TestResumeBrokenTargetKeepsBreakageAndReturnsBroken checks resume clears only the manual pause and reports broken when breakage remains.
func TestResumeBrokenTargetKeepsBreakageAndReturnsBroken(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = 24 * time.Hour
		gh.setBranch("main", "head-main")
	})
	env.start(t)
	ctx := context.Background()
	pauseTestSetBaseline(t, env, "main", "head-0", env.now)

	pausedAt := env.now
	if _, err := env.svc.Pause(ctx, PauseRequest{Target: "main", Reason: "incident", RequestedBy: "op-one"}); err != nil {
		t.Fatalf("Pause: %v", err)
	}

	row := pauseTestTargetRow(t, env, "main")
	brokenAt := pausedAt.Add(2 * time.Minute)
	fixID := int64(77)
	row.BrokenAt = &brokenAt
	row.BrokenHead = "broken-head"
	row.BrokenDetail = "unit failed"
	row.BrokenLastPassed = "last-good"
	row.FixSegmentID = &fixID
	if err := env.svc.store.updateTarget(env.db, row); err != nil {
		t.Fatalf("seeding breakage fields: %v", err)
	}
	rowBefore := pauseTestTargetRow(t, env, "main")
	env.clk.Advance(10 * time.Minute)
	resumedAt := env.clk.Now().UTC()

	resp, err := env.svc.Resume(ctx, ResumeRequest{Target: "main", Reason: "resume", RequestedBy: "op-two"})
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if resp.State != "broken" {
		t.Errorf("Resume state = %q, want broken", resp.State)
	}

	rowAfter := pauseTestTargetRow(t, env, "main")
	if rowAfter.Paused || rowAfter.PausedSince != nil || rowAfter.PausedReason != "" {
		t.Errorf("resume did not clear pause fields: %+v", rowAfter)
	}
	if !rowAfter.Updated.Equal(resumedAt) {
		t.Errorf("Updated = %v, want %v", rowAfter.Updated, resumedAt)
	}
	if rowAfter.BrokenAt == nil || !rowAfter.BrokenAt.Equal(brokenAt) || rowAfter.BrokenHead != "broken-head" || rowAfter.BrokenDetail != "unit failed" || rowAfter.BrokenLastPassed != "last-good" {
		t.Errorf("resume changed breakage fields: %+v, want %+v", rowAfter, rowBefore)
	}
	if rowAfter.FixSegmentID == nil || *rowAfter.FixSegmentID != fixID {
		t.Errorf("FixSegmentID = %v, want %d", rowAfter.FixSegmentID, fixID)
	}
	if rowAfter.TargetHead != rowBefore.TargetHead || rowAfter.NextBase != rowBefore.NextBase || rowAfter.LastLandedHead != rowBefore.LastLandedHead {
		t.Errorf("resume changed heads: after=%+v before=%+v", rowAfter, rowBefore)
	}

	events := pauseTestEvents(t, env, "main")
	if len(events) != 2 {
		t.Fatalf("events = %d, want pause and resume only: %+v", len(events), events)
	}
	resumed := events[1]
	if resumed.Type != "target_resumed" || !resumed.At.Equal(resumedAt) || !resumed.Since.Equal(pausedAt) || resumed.Reason != "resume" || resumed.RequestedBy != "op-two" {
		t.Errorf("resumed event = %+v", resumed)
	}
	for _, event := range events {
		if event.Type == "target_breakage_closed" {
			t.Errorf("resume appended a breakage closed event: %+v", event)
		}
	}
	if actions := pauseTestActions(t, env, "main"); len(actions) != 0 {
		t.Errorf("resume wrote actions: %+v", actions)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls = %d, want 0", calls)
	}
}

// TestPauseContextEndedReturnsBase500 checks that a canceled or expired context returns the base 500 problem.
func TestPauseContextEndedReturnsBase500(t *testing.T) {
	cases := []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
	}{
		{
			name: "canceled",
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
		},
		{
			name: "deadline exceeded",
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				return ctx, cancel
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newActorTestEnv(t, nil)
			pauseTestSeedTarget(t, env, "main", nil)
			ctx, cancel := tc.ctx()
			defer cancel()
			_, err := env.svc.Pause(ctx, PauseRequest{Target: "main", RequestedBy: "op"})
			if err == nil {
				t.Fatal("Pause with an ended context succeeded")
			}
			code, status, ext := problemCode(t, err)
			if code != "" || status != http.StatusInternalServerError {
				t.Errorf("problem = %q/%d, want base 500", code, status)
			}
			if len(ext) != 0 {
				t.Errorf("base 500 problem extensions = %v, want none", ext)
			}
		})
	}
}
