package train

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
)

func tickSeedTarget(t *testing.T, env *actorTestEnv, target, head string, observedAt time.Time) targetRow {
	t.Helper()
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, target)
	if err != nil {
		t.Fatalf("loading target %s: %v", target, err)
	}
	if !found {
		row = targetRow{Repo: env.repo, Target: target}
	}
	row.TargetHead = head
	row.NextBase = head
	row.LastLandedHead = head
	row.ObservedAt = supportTimePtr(observedAt)
	row.Updated = observedAt
	row.InvalidAt = nil
	if found {
		if err := env.svc.store.updateTarget(env.db, row); err != nil {
			t.Fatalf("updating target %s: %v", target, err)
		}
	} else {
		if err := env.svc.store.createTarget(env.db, row); err != nil {
			t.Fatalf("creating target %s: %v", target, err)
		}
	}
	return row
}

func tickSeedSegment(t *testing.T, env *actorTestEnv, target, branch, head, state string, checkPR *int) segmentRow {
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
		AcceptedAt:  supportTestTime,
	}
	if err := env.svc.store.insertSegment(env.db, &row); err != nil {
		t.Fatalf("inserting segment %s: %v", branch, err)
	}
	return row
}

func tickSeedRun(t *testing.T, env *actorTestEnv, segmentID, runID int64) runRow {
	t.Helper()
	row := runRow{
		SegmentID:   segmentID,
		GitHubRunID: runID,
		RunAttempt:  1,
		URL:         "https://example.test/runs",
		Started:     supportTimePtr(supportTestTime),
	}
	supportInsertRun(t, env.db, env.svc.store, &row)
	return row
}

func tickEvents(t *testing.T, env *actorTestEnv, target string) []Event {
	t.Helper()
	events, err := env.svc.store.eventsAfter(env.db, env.repo, target, 0, 0, 0)
	if err != nil {
		t.Fatalf("reading events for %s: %v", target, err)
	}
	return events
}

func tickPayloads(t *testing.T, env *actorTestEnv, target string) []map[string]any {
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

func tickActions(t *testing.T, env *actorTestEnv, target string) []actionRow {
	t.Helper()
	var rows []actionRow
	if err := env.db.Table("actions").Where("repo = ? AND target = ?", env.repo, target).Order("id ASC").Find(&rows).Error; err != nil {
		t.Fatalf("reading actions for %s: %v", target, err)
	}
	return rows
}

func tickDecodeIntent(t *testing.T, raw string) map[string]any {
	t.Helper()
	var intent map[string]any
	if err := json.Unmarshal([]byte(raw), &intent); err != nil {
		t.Fatalf("decoding action intent %q: %v", raw, err)
	}
	return intent
}

func tickJSONInt64s(t *testing.T, value any) []int64 {
	t.Helper()
	items, ok := value.([]any)
	if !ok {
		t.Fatalf("value %#v is not an array", value)
	}
	result := make([]int64, 0, len(items))
	for _, item := range items {
		number, ok := item.(float64)
		if !ok {
			t.Fatalf("array element %#v is not a number", item)
		}
		result = append(result, int64(number))
	}
	return result
}

func tickPayloadInt64(t *testing.T, payload map[string]any, key string) int64 {
	t.Helper()
	number, ok := payload[key].(float64)
	if !ok {
		t.Fatalf("payload %s = %#v, want number", key, payload[key])
	}
	return int64(number)
}

type recordingTickExtension struct {
	mu       sync.Mutex
	calls    int
	states   []tickState
	err      error
	callback func(ctx context.Context, a *targetActor, st *tickState) error
	next     tickExtension
}

func (e *recordingTickExtension) ExtendTick(ctx context.Context, a *targetActor, st *tickState) error {
	e.mu.Lock()
	e.calls++
	copyState := *st
	copyState.Open = append([]segmentRow(nil), st.Open...)
	e.states = append(e.states, copyState)
	callback := e.callback
	err := e.err
	next := e.next
	e.mu.Unlock()
	if callback != nil {
		if callbackErr := callback(ctx, a, st); callbackErr != nil {
			return callbackErr
		}
	}
	if err != nil {
		return err
	}
	if next != nil {
		return next.ExtendTick(ctx, a, st)
	}
	return nil
}

func (e *recordingTickExtension) snapshot() (int, []tickState) {
	e.mu.Lock()
	defer e.mu.Unlock()
	states := make([]tickState, len(e.states))
	for i, st := range e.states {
		states[i] = st
		states[i].Open = append([]segmentRow(nil), st.Open...)
	}
	return e.calls, states
}

type recordingTargetMissingHook struct {
	mu       sync.Mutex
	calls    int
	states   []tickState
	outcomes []voidOutcome
	err      error
	callback func(ctx context.Context, a *targetActor, st *tickState, outcome voidOutcome) error
}

func (h *recordingTargetMissingHook) CleanupTargetMissing(ctx context.Context, a *targetActor, st *tickState, outcome voidOutcome) error {
	h.mu.Lock()
	h.calls++
	copyState := *st
	copyState.Open = append([]segmentRow(nil), st.Open...)
	h.states = append(h.states, copyState)
	copyOutcome := outcome
	copyOutcome.VoidedSegments = append([]int64(nil), outcome.VoidedSegments...)
	copyOutcome.ActionIDs = append([]int64(nil), outcome.ActionIDs...)
	h.outcomes = append(h.outcomes, copyOutcome)
	callback := h.callback
	err := h.err
	h.mu.Unlock()
	if callback != nil {
		if callbackErr := callback(ctx, a, st, outcome); callbackErr != nil {
			return callbackErr
		}
	}
	return err
}

func (h *recordingTargetMissingHook) snapshot() (int, []tickState, []voidOutcome) {
	h.mu.Lock()
	defer h.mu.Unlock()
	states := make([]tickState, len(h.states))
	for i, st := range h.states {
		states[i] = st
		states[i].Open = append([]segmentRow(nil), st.Open...)
	}
	outcomes := make([]voidOutcome, len(h.outcomes))
	for i, outcome := range h.outcomes {
		outcomes[i] = outcome
		outcomes[i].VoidedSegments = append([]int64(nil), outcome.VoidedSegments...)
		outcomes[i].ActionIDs = append([]int64(nil), outcome.ActionIDs...)
	}
	return h.calls, states, outcomes
}

func tickSubscribe(t *testing.T, env *actorTestEnv, target string, max int) (*testWatcher, *targetActor, watchSubscription) {
	t.Helper()
	actor, err := env.svc.ensureActor(target)
	if err != nil {
		t.Fatalf("ensuring actor %s: %v", target, err)
	}
	watcher := newTestWatcher(max)
	sub, ok := actor.subscribeWatch(context.Background(), watcher)
	if !ok {
		t.Fatalf("subscribeWatch for %s returned false", target)
	}
	return watcher, actor, sub
}

func tickOpenSegmentIDs(t *testing.T, env *actorTestEnv, target string) []int64 {
	t.Helper()
	open, err := env.svc.store.openSegments(env.db, env.repo, target)
	if err != nil {
		t.Fatalf("listing open segments: %v", err)
	}
	ids := make([]int64, 0, len(open))
	for _, seg := range open {
		ids = append(ids, seg.ID)
	}
	return ids
}

// TestTickTargetMissing checks target_missing updates the target, voids open segments, emits events and closes watchers.
func TestTickTargetMissing(t *testing.T) {
	t.Run("voids segments closes watchers and emits events", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		ctx := context.Background()
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		checkPR := 101
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "checking", &checkPR)
		run := tickSeedRun(t, env, seg2.ID, 902)

		watcher, actor, sub := tickSubscribe(t, env, "main", 10)
		if sub.Target != "main" || sub.Cursor != 0 || !sub.ObservedAt.Equal(oldObserved) {
			t.Errorf("subscription = %+v, want cursor 0 observed %v", sub, oldObserved)
		}
		signal := actor.eventSignal()
		ext := &recordingTickExtension{}
		env.svc.tickExtension = ext
		env.svc.pendingActionHook = nil
		env.gh.removeBranch("main")

		if err := env.svc.TickNow(ctx, "main"); err != nil {
			t.Fatalf("TickNow missing target: %v", err)
		}
		row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil || !found {
			t.Fatalf("loading target: found=%v err=%v", found, err)
		}
		if row.InvalidAt == nil || !row.InvalidAt.Equal(env.now) {
			t.Errorf("invalid_at = %v, want %v", row.InvalidAt, env.now)
		}
		if row.TargetHead != "head-0" || row.NextBase != "head-0" || row.LastLandedHead != "head-0" {
			t.Errorf("target heads = %q/%q/%q, want head-0", row.TargetHead, row.NextBase, row.LastLandedHead)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(oldObserved) {
			t.Errorf("observed_at = %v, want unchanged %v", row.ObservedAt, oldObserved)
		}
		if !row.Updated.Equal(env.now) {
			t.Errorf("updated = %v, want %v", row.Updated, env.now)
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 0 {
			t.Errorf("open segments after missing target = %v, want none", ids)
		}
		for _, id := range []int64{seg1.ID, seg2.ID} {
			seg, ok, err := env.svc.store.segmentByID(env.db, id)
			if err != nil || !ok {
				t.Fatalf("loading segment %d: ok=%v err=%v", id, ok, err)
			}
			if seg.State != "voided" || seg.Ended == nil || !seg.Ended.Equal(env.now) || seg.Why != "" {
				t.Errorf("segment %d = state %q ended %v why %q", id, seg.State, seg.Ended, seg.Why)
			}
		}

		events := tickEvents(t, env, "main")
		if len(events) != 3 {
			t.Fatalf("events = %+v, want 3", events)
		}
		wantTypes := []string{"segment_voided", "segment_voided", "target_missing"}
		for i, want := range wantTypes {
			if events[i].Type != want || events[i].Target != "main" || events[i].SchemaVersion != 1 {
				t.Errorf("event %d = %+v, want type %s target main schema 1", i, events[i], want)
			}
			if i > 0 && events[i].ID <= events[i-1].ID {
				t.Errorf("event ids not ascending: %d then %d", events[i-1].ID, events[i].ID)
			}
		}
		payloads := tickPayloads(t, env, "main")
		for i, seg := range []segmentRow{seg1, seg2} {
			payload := payloads[i]
			if payload["reason"] != "target_missing" {
				t.Errorf("event %d reason = %v, want target_missing", i, payload["reason"])
			}
			if payload["by"] != "system" || payload["reason_detail"] != "" {
				t.Errorf("event %d by/reason_detail = %v/%v", i, payload["by"], payload["reason_detail"])
			}
			if payload["next_base"] != "head-0" {
				t.Errorf("event %d next_base = %v, want head-0", i, payload["next_base"])
			}
			if tickPayloadInt64(t, payload, "segment_id") != seg.ID {
				t.Errorf("event %d segment_id = %v, want %d", i, payload["segment_id"], seg.ID)
			}
			if payload["branch"] != seg.Branch || payload["head"] != seg.Head {
				t.Errorf("event %d branch/head = %v/%v, want %s/%s", i, payload["branch"], payload["head"], seg.Branch, seg.Head)
			}
			if payload["schema_version"] != float64(1) {
				t.Errorf("event %d schema_version = %v", i, payload["schema_version"])
			}
		}
		missing := payloads[2]
		if missing["target"] != "main" || missing["last_head"] != "head-0" {
			t.Errorf("target_missing payload target/last_head = %v/%v", missing["target"], missing["last_head"])
		}
		if got := tickJSONInt64s(t, missing["voided_segments"]); len(got) != 2 || got[0] != seg1.ID || got[1] != seg2.ID {
			t.Errorf("target_missing voided_segments = %v, want [%d %d]", got, seg1.ID, seg2.ID)
		}
		if missing["schema_version"] != float64(1) {
			t.Errorf("target_missing schema_version = %v", missing["schema_version"])
		}
		if events[2].LastHead != "head-0" || len(events[2].VoidedSegments) != 2 {
			t.Errorf("target_missing event struct = %+v", events[2])
		}

		actions := tickActions(t, env, "main")
		if len(actions) != 2 {
			t.Fatalf("actions = %+v, want 2 pending intents", actions)
		}
		if actions[0].Kind != "close_check_request" || actions[0].Status != "pending" || !actions[0].Created.Equal(env.now) {
			t.Errorf("action 0 = %+v", actions[0])
		}
		closeIntent := tickDecodeIntent(t, actions[0].Intent)
		if closeIntent["number"] != float64(checkPR) || closeIntent["branch"] != seg2.Branch || closeIntent["head"] != seg2.Head {
			t.Errorf("close intent = %v", closeIntent)
		}
		if _, ok := closeIntent["check_pr"]; ok {
			t.Errorf("close intent unexpectedly uses check_pr: %v", closeIntent)
		}
		if actions[1].Kind != "cancel_run" || actions[1].Status != "pending" || !actions[1].Created.Equal(env.now) {
			t.Errorf("action 1 = %+v", actions[1])
		}
		cancelIntent := tickDecodeIntent(t, actions[1].Intent)
		if cancelIntent["run_id"] != float64(run.GitHubRunID) || cancelIntent["segment_id"] != float64(seg2.ID) {
			t.Errorf("cancel intent = %v", cancelIntent)
		}
		if len(env.gh.closedCheckRequests()) != 0 || len(env.gh.cancelledRunCalls()) != 0 {
			t.Error("tick executed GitHub cancel or close actions instead of leaving pending intents")
		}

		if !watcher.isClosed() {
			t.Error("watcher was not closed on target missing")
		}
		if received := watcher.snapshot(); len(received) != 3 || received[2].Type != "target_missing" {
			t.Errorf("watcher events = %+v, want three events ending with target_missing", received)
		}
		select {
		case <-signal:
		default:
			t.Error("event waiter was not woken by target missing commit")
		}
		if calls, _ := ext.snapshot(); calls != 0 {
			t.Errorf("tick extension called %d times on missing target, want 0", calls)
		}
		calls := env.gh.branchHeadCalls()
		if len(calls) != 1 || calls[0] != "main" {
			t.Errorf("BranchHead calls = %v, want [main]", calls)
		}

		env.gh.setBranch("main", "back-head")
		if err := env.svc.TickNow(ctx, "main"); err != nil {
			t.Fatalf("TickNow on invalid target: %v", err)
		}
		if env.gh.totalBranchHeadCalls() != 1 {
			t.Errorf("invalid target tick accessed GitHub: calls = %v", env.gh.branchHeadCalls())
		}
		if events := tickEvents(t, env, "main"); len(events) != 3 {
			t.Errorf("events after second tick = %d, want 3", len(events))
		}
		if row2, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main"); row2.InvalidAt == nil || !row2.InvalidAt.Equal(env.now) {
			t.Errorf("invalid_at changed on skipped tick: %v", row2.InvalidAt)
		}

		recovered, perr := env.svc.actorFor(ctx, "main", targetAutoRegister)
		if perr != nil || recovered == nil {
			t.Fatalf("entry recovery after missing: actor=%v err=%v", recovered, perr)
		}
		row3, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row3.InvalidAt != nil || row3.TargetHead != "back-head" || row3.NextBase != "back-head" || row3.LastLandedHead != "back-head" {
			t.Errorf("recovered row = %+v", row3)
		}
		if env.gh.totalBranchHeadCalls() != 2 {
			t.Errorf("BranchHead calls after entry recovery = %v, want 2", env.gh.branchHeadCalls())
		}
		if events := tickEvents(t, env, "main"); len(events) != 3 {
			t.Errorf("entry recovery appended events: count = %d", len(events))
		}
	})

	t.Run("empty queue keeps empty voided_segments array", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		env.gh.removeBranch("main")
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 1 || events[0].Type != "target_missing" {
			t.Fatalf("events = %+v, want one target_missing", events)
		}
		payloads := tickPayloads(t, env, "main")
		voided, ok := payloads[0]["voided_segments"].([]any)
		if !ok || len(voided) != 0 {
			t.Errorf("voided_segments = %#v, want empty array", payloads[0]["voided_segments"])
		}
		if payloads[0]["last_head"] != "head-0" {
			t.Errorf("last_head = %v, want head-0", payloads[0]["last_head"])
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.NextBase != "head-0" || row.TargetHead != "head-0" {
			t.Errorf("row heads after missing = %q/%q, want head-0", row.TargetHead, row.NextBase)
		}
	})

	t.Run("first tick on uninitialized default target missing", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
			t.Fatalf("Start called GitHub %d times, want 0", calls)
		}
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow first missing tick: %v", err)
		}
		row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil || !found {
			t.Fatalf("loading default target: found=%v err=%v", found, err)
		}
		if row.InvalidAt == nil || !row.InvalidAt.Equal(env.now) {
			t.Errorf("invalid_at = %v, want %v", row.InvalidAt, env.now)
		}
		if row.TargetHead != "" || row.NextBase != "" || row.ObservedAt != nil {
			t.Errorf("uninitialized row changed heads or observed_at: %+v", row)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 1 || events[0].Type != "target_missing" {
			t.Fatalf("events = %+v, want one target_missing", events)
		}
		payloads := tickPayloads(t, env, "main")
		if payloads[0]["last_head"] != "" {
			t.Errorf("last_head = %v, want empty", payloads[0]["last_head"])
		}
		if voided, ok := payloads[0]["voided_segments"].([]any); !ok || len(voided) != 0 {
			t.Errorf("voided_segments = %#v, want empty array", payloads[0]["voided_segments"])
		}
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("second TickNow: %v", err)
		}
		if calls := env.gh.totalBranchHeadCalls(); calls != 1 {
			t.Errorf("BranchHead calls after invalid skip = %d, want 1", calls)
		}
		if events := tickEvents(t, env, "main"); len(events) != 1 {
			t.Errorf("events after invalid skip = %d, want 1", len(events))
		}
	})

	t.Run("TickNow unknown target returns not-found", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		err := env.svc.TickNow(context.Background(), "integ/unknown")
		if err == nil {
			t.Fatal("TickNow on unknown target succeeded")
		}
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:not-found" || status != 404 {
			t.Errorf("TickNow unknown problem = %s/%d, want not-found/404", code, status)
		}
		if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
			t.Errorf("TickNow unknown called GitHub %d times", calls)
		}
	})
}

// TestTickTargetMissingRetiresActorAndRecoversOnce checks target_missing retires the actor and recovery adds the event only once.
func TestTickTargetMissingRetiresActorAndRecoversOnce(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	ctx := context.Background()
	oldActor := env.defaultActor(t)

	env.gh.removeBranch("main")
	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow marking target missing: %v", err)
	}
	if _, ok := env.svc.actorByTarget("main"); ok {
		t.Fatal("target actor still registered after target_missing")
	}
	select {
	case <-oldActor.done:
	case <-time.After(testHangTimeout):
		t.Fatal("retired target actor did not stop")
	}
	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("second TickNow on invalid target: %v", err)
	}
	if _, ok := env.svc.actorByTarget("main"); ok {
		t.Fatal("invalid target tick recreated an actor")
	}
	events := tickEvents(t, env, "main")
	if len(events) != 1 || events[0].Type != "target_missing" {
		t.Fatalf("events = %+v, want one target_missing", events)
	}

	if _, err := env.svc.Events(ctx, EventsRequest{Target: "main"}); err == nil {
		t.Fatal("events query on target_missing target succeeded")
	} else {
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:not-found" || status != 404 {
			t.Errorf("events query problem = %s/%d, want not-found/404", code, status)
		}
	}
	if _, err := env.svc.Status(ctx, StatusRequest{Target: "main"}); err == nil {
		t.Fatal("status query on target_missing target succeeded")
	} else {
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:not-found" || status != 404 {
			t.Errorf("status query problem = %s/%d, want not-found/404", code, status)
		}
	}
	if _, ok := env.svc.actorByTarget("main"); ok {
		t.Fatal("invalid target query created an actor")
	}

	env.gh.setBranch("main", "back-head")
	newActor, perr := env.svc.actorFor(ctx, "main", targetAutoRegister)
	if perr != nil {
		t.Fatalf("recovering target: %v", perr)
	}
	if newActor == oldActor {
		t.Error("recovery reused the retired target actor")
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading recovered target: found=%v err=%v", found, err)
	}
	if row.InvalidAt != nil || row.TargetHead != "back-head" || row.NextBase != "back-head" || row.LastLandedHead != "back-head" {
		t.Errorf("recovered row = %+v, want back-head baseline", row)
	}
	if got := tickEvents(t, env, "main"); len(got) != 1 || got[0].Type != "target_missing" {
		t.Errorf("events after recovery = %+v, want one target_missing", got)
	}
	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow after recovery: %v", err)
	}
	if got := tickEvents(t, env, "main"); len(got) != 1 || got[0].Type != "target_missing" {
		t.Errorf("events after recovered tick = %+v, want one target_missing", got)
	}
}

// TestTickTargetMissingRecoveryDuringCleanupHook checks actorFor recovery obtains a live actor while target_missing cleanup is still running.
func TestTickTargetMissingRecoveryDuringCleanupHook(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	ctx := context.Background()
	oldActor := env.defaultActor(t)

	env.gh.removeBranch("main")
	entered := make(chan struct{})
	release := make(chan struct{})
	cleanup := &recordingTargetMissingHook{}
	cleanup.callback = func(ctx context.Context, a *targetActor, st *tickState, outcome voidOutcome) error {
		close(entered)
		<-release
		return nil
	}
	env.svc.targetMissingHook = cleanup
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	tickDone := make(chan error, 1)
	go func() {
		tickDone <- env.svc.TickNow(ctx, "main")
	}()
	select {
	case <-entered:
	case <-time.After(testHangTimeout):
		t.Fatal("target_missing cleanup hook did not start")
	}

	env.gh.setBranch("main", "back-head")
	recoverCtx, cancelRecover := context.WithTimeout(ctx, 2*time.Second)
	defer cancelRecover()
	recovered, perr := env.svc.actorFor(recoverCtx, "main", targetAutoRegister)
	if perr != nil {
		t.Fatalf("actorFor recovery during cleanup hook: %v", perr)
	}
	if recovered == nil || recovered == oldActor {
		t.Fatalf("recovered actor = %v, want live replacement distinct from %v", recovered, oldActor)
	}
	if recovered.isStopping() {
		t.Error("recovered actor is stopping")
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading recovered target: found=%v err=%v", found, err)
	}
	if row.InvalidAt != nil || row.TargetHead != "back-head" || row.NextBase != "back-head" || row.LastLandedHead != "back-head" {
		t.Errorf("recovered target row = %+v, want back-head baseline with invalid_at cleared", row)
	}

	close(release)
	select {
	case err := <-tickDone:
		if err != nil {
			t.Fatalf("TickNow: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("TickNow did not finish after cleanup hook release")
	}
}

type blockingWatcher struct {
	entered   chan struct{}
	release   chan struct{}
	enterOnce sync.Once
	blockOnce sync.Once
}

func newBlockingWatcher() *blockingWatcher {
	return &blockingWatcher{entered: make(chan struct{}), release: make(chan struct{})}
}

func (w *blockingWatcher) enqueue(Event) bool {
	w.enterOnce.Do(func() { close(w.entered) })
	<-w.release
	return true
}

func (w *blockingWatcher) close() {}

func (w *blockingWatcher) unblock() {
	w.blockOnce.Do(func() { close(w.release) })
}

// TestTickTargetMissingRecoveryDuringEventDelivery checks actorFor recovery returns a live actor when its commit task is queued on the retiring actor during target_missing event delivery.
func TestTickTargetMissingRecoveryDuringEventDelivery(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	ctx := context.Background()
	oldActor := env.defaultActor(t)

	watcher := newBlockingWatcher()
	t.Cleanup(watcher.unblock)
	if _, ok := oldActor.subscribeWatch(ctx, watcher); !ok {
		t.Fatal("subscribeWatch returned false")
	}

	env.gh.removeBranch("main")
	tickDone := make(chan error, 1)
	go func() {
		tickDone <- env.svc.TickNow(ctx, "main")
	}()
	select {
	case <-watcher.entered:
	case <-time.After(testHangTimeout):
		t.Fatal("target_missing event delivery did not start")
	}

	env.gh.setBranch("main", "back-head")
	var recovered *targetActor
	var recoverErr error
	recoverDone := make(chan struct{})
	go func() {
		actor, perr := env.svc.actorFor(ctx, "main", targetAutoRegister)
		recovered = actor
		if perr != nil {
			recoverErr = perr
		}
		close(recoverDone)
	}()
	waitForActorPending(t, oldActor, 2)
	watcher.unblock()

	select {
	case err := <-tickDone:
		if err != nil {
			t.Fatalf("TickNow: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("TickNow did not finish after event delivery release")
	}
	select {
	case <-recoverDone:
	case <-time.After(testHangTimeout):
		t.Fatal("actorFor recovery did not finish")
	}
	if recoverErr != nil {
		t.Fatalf("actorFor recovery: %v", recoverErr)
	}
	if recovered == nil {
		t.Fatal("actorFor recovery returned no actor")
	}
	if recovered == oldActor {
		t.Errorf("recovered actor reused the retiring actor")
	}
	if recovered.isStopping() {
		t.Errorf("recovered actor is stopping")
	}
	if current, ok := env.svc.actorByTarget("main"); !ok || current != recovered {
		t.Errorf("current target actor = %v (registered=%v), want recovered actor %v", current, ok, recovered)
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading recovered target: found=%v err=%v", found, err)
	}
	if row.InvalidAt != nil || row.TargetHead != "back-head" || row.NextBase != "back-head" || row.LastLandedHead != "back-head" {
		t.Errorf("recovered target row = %+v, want back-head baseline with invalid_at cleared", row)
	}
	runCtx, cancelRun := context.WithTimeout(ctx, testHangTimeout)
	defer cancelRun()
	if err := recovered.run(runCtx, func() error { return nil }); err != nil {
		t.Errorf("operation on recovered actor error = %v, want nil", err)
	}
	if events := tickEvents(t, env, "main"); len(events) != 1 || events[0].Type != "target_missing" {
		t.Errorf("events after recovery = %+v, want one target_missing", events)
	}
}

// TestTickTargetExternalChange checks external target head changes update the target, void segments and emit target_changed_externally.
func TestTickTargetExternalChange(t *testing.T) {
	t.Run("voids all segments and updates baseline", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		ctx := context.Background()
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		checkPR := 102
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "checking", &checkPR)
		run := tickSeedRun(t, env, seg2.ID, 903)
		env.gh.setBranch(seg1.Branch, seg1.Head)
		env.gh.setBranch(seg2.Branch, seg2.Head)

		watcher, actor, _ := tickSubscribe(t, env, "main", 10)
		signal := actor.eventSignal()
		ext := &recordingTickExtension{}
		env.svc.tickExtension = ext
		env.svc.pendingActionHook = nil
		env.gh.setBranch("main", "new-head")

		if err := env.svc.TickNow(ctx, "main"); err != nil {
			t.Fatalf("TickNow external change: %v", err)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.TargetHead != "new-head" || row.LastLandedHead != "new-head" || row.NextBase != "new-head" {
			t.Errorf("target baseline = %q/%q/%q, want new-head", row.TargetHead, row.LastLandedHead, row.NextBase)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) || !row.Updated.Equal(env.now) {
			t.Errorf("timestamps observed_at=%v updated=%v, want %v", row.ObservedAt, row.Updated, env.now)
		}
		if row.InvalidAt != nil {
			t.Errorf("invalid_at = %v, want nil", row.InvalidAt)
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 0 {
			t.Errorf("open segments after external change = %v", ids)
		}
		calls := env.gh.branchHeadCalls()
		if len(calls) != 1 || calls[0] != "main" {
			t.Errorf("BranchHead calls = %v, want only main", calls)
		}

		events := tickEvents(t, env, "main")
		if len(events) != 3 {
			t.Fatalf("events = %+v, want two segment_voided and target_changed_externally", events)
		}
		wantTypes := []string{"segment_voided", "segment_voided", "target_changed_externally"}
		for i, want := range wantTypes {
			if events[i].Type != want || events[i].Target != "main" || events[i].SchemaVersion != 1 {
				t.Errorf("event %d = %+v, want %s", i, events[i], want)
			}
		}
		payloads := tickPayloads(t, env, "main")
		for i, seg := range []segmentRow{seg1, seg2} {
			payload := payloads[i]
			if payload["reason"] != "target_changed" || payload["by"] != "system" || payload["reason_detail"] != "" {
				t.Errorf("segment_voided %d = %v", i, payload)
			}
			if payload["next_base"] != "new-head" {
				t.Errorf("segment_voided %d next_base = %v, want new-head", i, payload["next_base"])
			}
			if tickPayloadInt64(t, payload, "segment_id") != seg.ID {
				t.Errorf("segment_voided %d segment_id = %v, want %d", i, payload["segment_id"], seg.ID)
			}
		}
		changed := payloads[2]
		if changed["target"] != "main" || changed["previous_head"] != "head-0" || changed["new_head"] != "new-head" {
			t.Errorf("target_changed_externally payload = %v", changed)
		}
		if got := tickJSONInt64s(t, changed["voided_segments"]); len(got) != 2 || got[0] != seg1.ID || got[1] != seg2.ID {
			t.Errorf("voided_segments = %v, want [%d %d]", got, seg1.ID, seg2.ID)
		}
		if changed["schema_version"] != float64(1) {
			t.Errorf("schema_version = %v", changed["schema_version"])
		}

		actions := tickActions(t, env, "main")
		if len(actions) != 2 {
			t.Fatalf("actions = %+v, want two pending intents", actions)
		}
		if actions[0].Kind != "close_check_request" || actions[1].Kind != "cancel_run" || actions[0].Status != "pending" || actions[1].Status != "pending" {
			t.Errorf("actions = %+v", actions)
		}
		closeIntent := tickDecodeIntent(t, actions[0].Intent)
		if closeIntent["number"] != float64(checkPR) || closeIntent["head"] != seg2.Head {
			t.Errorf("close intent = %v", closeIntent)
		}
		cancelIntent := tickDecodeIntent(t, actions[1].Intent)
		if cancelIntent["run_id"] != float64(run.GitHubRunID) || cancelIntent["segment_id"] != float64(seg2.ID) {
			t.Errorf("cancel intent = %v", cancelIntent)
		}

		if watcher.isClosed() {
			t.Error("watcher closed on external change")
		}
		if received := watcher.snapshot(); len(received) != 3 || received[2].Type != "target_changed_externally" {
			t.Errorf("watcher events = %+v", received)
		}
		select {
		case <-signal:
		default:
			t.Error("event waiter not woken by external change commit")
		}
		callsCount, states := ext.snapshot()
		if callsCount != 1 || len(states) != 1 {
			t.Fatalf("extension calls = %d states = %d, want 1", callsCount, len(states))
		}
		st := states[0]
		if st.Target.NextBase != "new-head" || len(st.Open) != 0 || !st.ObservedAt.Equal(env.now) {
			t.Errorf("extension state = %+v", st)
		}
	})

	t.Run("empty queue still emits target_changed_externally", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		watcher, _, _ := tickSubscribe(t, env, "main", 10)
		ext := &recordingTickExtension{}
		env.svc.tickExtension = ext
		env.gh.setBranch("main", "new-head")
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.TargetHead != "new-head" || row.LastLandedHead != "new-head" || row.NextBase != "new-head" {
			t.Errorf("row baseline = %q/%q/%q", row.TargetHead, row.LastLandedHead, row.NextBase)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 1 || events[0].Type != "target_changed_externally" {
			t.Fatalf("events = %+v", events)
		}
		payloads := tickPayloads(t, env, "main")
		if voided, ok := payloads[0]["voided_segments"].([]any); !ok || len(voided) != 0 {
			t.Errorf("voided_segments = %#v, want empty array", payloads[0]["voided_segments"])
		}
		if watcher.isClosed() {
			t.Error("watcher closed on external change")
		}
		if calls, states := ext.snapshot(); calls != 1 || len(states[0].Open) != 0 {
			t.Errorf("extension calls=%d state=%+v", calls, states)
		}
	})

	t.Run("head equals first open passed segment head records landing", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg := tickSeedSegment(t, env, "main", "train/main/1", "landing-head", "passed", nil)
		env.gh.setBranch(seg.Branch, seg.Head)
		watcher, _, _ := tickSubscribe(t, env, "main", 10)
		ext := &recordingTickExtension{}
		env.svc.tickExtension = ext
		env.gh.setBranch("main", seg.Head)

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow head at segment head: %v", err)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.TargetHead != seg.Head || row.LastLandedHead != seg.Head || row.NextBase != seg.Head {
			t.Errorf("row = target_head %q last_landed %q next_base %q", row.TargetHead, row.LastLandedHead, row.NextBase)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) {
			t.Errorf("observed_at = %v, want %v", row.ObservedAt, env.now)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 1 || events[0].Type != "segment_landed" || events[0].SegmentID != seg.ID {
			t.Errorf("events = %+v, want one segment_landed", events)
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 0 {
			t.Errorf("open segment ids = %v, want none", ids)
		}
		if calls := env.gh.branchHeadCalls(); len(calls) == 0 || calls[0] != "main" {
			t.Errorf("BranchHead calls = %v, want main first", calls)
		} else {
			for _, branch := range calls[1:] {
				if branch != seg.Branch {
					t.Errorf("unexpected BranchHead call %q after main (calls = %v)", branch, calls)
				}
			}
		}
		if received := watcher.snapshot(); len(received) != 1 || received[0].Type != "segment_landed" {
			t.Errorf("watcher received %+v, want one segment_landed", received)
		}
		if calls, states := ext.snapshot(); calls != 1 || len(states[0].Open) != 0 {
			t.Errorf("extension calls=%d state=%+v", calls, states)
		}
	})
}

// TestTickBranchChangedAndMissing checks changed or missing segment branches void the affected and later segments.
func TestTickBranchChangedAndMissing(t *testing.T) {
	t.Run("changed branch voids segment and successors", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		checkPR := 104
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "checking", &checkPR)
		run := tickSeedRun(t, env, seg2.ID, 905)
		seg3 := tickSeedSegment(t, env, "main", "train/main/3", "seg-head-3", "passed", nil)
		env.gh.setBranch(seg1.Branch, seg1.Head)
		env.gh.setBranch(seg2.Branch, "changed-seg-head")
		env.gh.setBranch(seg3.Branch, seg3.Head)

		watcher, actor, _ := tickSubscribe(t, env, "main", 10)
		signal := actor.eventSignal()
		ext := &recordingTickExtension{}
		env.svc.tickExtension = ext
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.TargetHead != "head-0" || row.LastLandedHead != "head-0" || row.NextBase != seg1.Head {
			t.Errorf("row = target_head %q last_landed %q next_base %q, want head-0/head-0/%s", row.TargetHead, row.LastLandedHead, row.NextBase, seg1.Head)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) || !row.Updated.Equal(env.now) {
			t.Errorf("observed_at=%v updated=%v, want %v", row.ObservedAt, row.Updated, env.now)
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 1 || ids[0] != seg1.ID {
			t.Errorf("open ids = %v, want [%d]", ids, seg1.ID)
		}
		calls := env.gh.branchHeadCalls()
		wantCalls := []string{"main", seg1.Branch, seg2.Branch}
		if len(calls) != len(wantCalls) {
			t.Fatalf("BranchHead calls = %v, want %v", calls, wantCalls)
		}
		for i := range wantCalls {
			if calls[i] != wantCalls[i] {
				t.Errorf("BranchHead call %d = %s, want %s", i, calls[i], wantCalls[i])
			}
		}

		events := tickEvents(t, env, "main")
		if len(events) != 2 {
			t.Fatalf("events = %+v, want 2 segment_voided", events)
		}
		if events[0].Type != "segment_voided" || events[1].Type != "segment_voided" {
			t.Errorf("event types = %s, %s", events[0].Type, events[1].Type)
		}
		payloads := tickPayloads(t, env, "main")
		wantReasons := []string{"branch_changed", "superseded"}
		wantSegments := []segmentRow{seg2, seg3}
		for i := range wantSegments {
			payload := payloads[i]
			if payload["reason"] != wantReasons[i] {
				t.Errorf("event %d reason = %v, want %s", i, payload["reason"], wantReasons[i])
			}
			if payload["by"] != "system" || payload["reason_detail"] != "" || payload["next_base"] != seg1.Head {
				t.Errorf("event %d by/reason_detail/next_base = %v/%v/%v", i, payload["by"], payload["reason_detail"], payload["next_base"])
			}
			if tickPayloadInt64(t, payload, "segment_id") != wantSegments[i].ID {
				t.Errorf("event %d segment_id = %v, want %d", i, payload["segment_id"], wantSegments[i].ID)
			}
			if payload["branch"] != wantSegments[i].Branch || payload["head"] != wantSegments[i].Head {
				t.Errorf("event %d branch/head = %v/%v", i, payload["branch"], payload["head"])
			}
		}

		actions := tickActions(t, env, "main")
		if len(actions) != 2 {
			t.Fatalf("actions = %+v, want two pending intents", actions)
		}
		closeIntent := tickDecodeIntent(t, actions[0].Intent)
		if actions[0].Kind != "close_check_request" || closeIntent["number"] != float64(checkPR) {
			t.Errorf("close action = %+v intent=%v", actions[0], closeIntent)
		}
		cancelIntent := tickDecodeIntent(t, actions[1].Intent)
		if actions[1].Kind != "cancel_run" || cancelIntent["run_id"] != float64(run.GitHubRunID) {
			t.Errorf("cancel action = %+v intent=%v", actions[1], cancelIntent)
		}

		if watcher.isClosed() {
			t.Error("watcher closed on branch change")
		}
		if received := watcher.snapshot(); len(received) != 2 {
			t.Errorf("watcher received %d events, want 2", len(received))
		}
		select {
		case <-signal:
		default:
			t.Error("event waiter not woken by branch change commit")
		}
		callsCount, states := ext.snapshot()
		if callsCount != 1 || len(states) != 1 {
			t.Fatalf("extension calls = %d states = %d", callsCount, len(states))
		}
		st := states[0]
		if len(st.Open) != 1 || st.Open[0].ID != seg1.ID || st.Target.NextBase != seg1.Head || !st.ObservedAt.Equal(env.now) || !st.At.Equal(env.now) {
			t.Errorf("extension state = %+v", st)
		}
	})

	t.Run("missing branch falls back to target head", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		checkPR := 106
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "checking", &checkPR)
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "accepted", nil)
		env.gh.setBranch(seg2.Branch, seg2.Head)
		watcher, _, _ := tickSubscribe(t, env, "main", 10)
		ext := &recordingTickExtension{}
		env.svc.tickExtension = ext
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow missing branch: %v", err)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.TargetHead != "head-0" || row.LastLandedHead != "head-0" || row.NextBase != "head-0" {
			t.Errorf("row baseline = %q/%q/%q, want head-0", row.TargetHead, row.LastLandedHead, row.NextBase)
		}
		calls := env.gh.branchHeadCalls()
		if len(calls) != 2 || calls[0] != "main" || calls[1] != seg1.Branch {
			t.Errorf("BranchHead calls = %v, want [main %s]", calls, seg1.Branch)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 2 {
			t.Fatalf("events = %+v, want 2", events)
		}
		payloads := tickPayloads(t, env, "main")
		if payloads[0]["reason"] != "branch_changed" || payloads[1]["reason"] != "superseded" {
			t.Errorf("reasons = %v/%v", payloads[0]["reason"], payloads[1]["reason"])
		}
		if payloads[0]["next_base"] != "head-0" || payloads[1]["next_base"] != "head-0" {
			t.Errorf("next_base = %v/%v, want head-0", payloads[0]["next_base"], payloads[1]["next_base"])
		}
		if tickPayloadInt64(t, payloads[0], "segment_id") != seg1.ID || tickPayloadInt64(t, payloads[1], "segment_id") != seg2.ID {
			t.Errorf("voided ids mismatch")
		}
		if actions := tickActions(t, env, "main"); len(actions) != 1 || actions[0].Kind != "close_check_request" {
			t.Errorf("actions = %+v, want one close_check_request", actions)
		}
		if watcher.isClosed() {
			t.Error("watcher closed on branch missing")
		}
		if callsCount, states := ext.snapshot(); callsCount != 1 || len(states[0].Open) != 0 {
			t.Errorf("extension calls=%d state=%+v", callsCount, states)
		}
	})

	t.Run("unchanged branches preserve queue", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "passed", nil)
		queuedRow, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		queuedRow.NextBase = seg2.Head
		if err := env.svc.store.updateTarget(env.db, queuedRow); err != nil {
			t.Fatalf("updating queued target: %v", err)
		}
		env.gh.setBranch(seg1.Branch, seg1.Head)
		env.gh.setBranch(seg2.Branch, seg2.Head)
		watcher, _, _ := tickSubscribe(t, env, "main", 10)
		ext := &recordingTickExtension{}
		env.svc.tickExtension = ext
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.TargetHead != "head-0" || row.LastLandedHead != "head-0" || row.NextBase != seg2.Head {
			t.Errorf("row = %q/%q/%q, want head-0/head-0/%s", row.TargetHead, row.LastLandedHead, row.NextBase, seg2.Head)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) || !row.Updated.Equal(env.now) {
			t.Errorf("observed_at=%v updated=%v, want %v", row.ObservedAt, row.Updated, env.now)
		}
		calls := env.gh.branchHeadCalls()
		wantCalls := []string{"main", seg1.Branch, seg2.Branch}
		if len(calls) != len(wantCalls) {
			t.Fatalf("BranchHead calls = %v, want %v", calls, wantCalls)
		}
		for i := range wantCalls {
			if calls[i] != wantCalls[i] {
				t.Errorf("call %d = %s, want %s", i, calls[i], wantCalls[i])
			}
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 2 || ids[0] != seg1.ID || ids[1] != seg2.ID {
			t.Errorf("open ids = %v, want [%d %d]", ids, seg1.ID, seg2.ID)
		}
		if events := tickEvents(t, env, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none", events)
		}
		if received := watcher.snapshot(); len(received) != 0 || watcher.isClosed() {
			t.Errorf("watcher events=%+v closed=%v", received, watcher.isClosed())
		}
		if callsCount, states := ext.snapshot(); callsCount != 1 || len(states[0].Open) != 2 {
			t.Errorf("extension calls=%d state=%+v", callsCount, states)
		}
	})

	t.Run("extension error keeps committed base state", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "accepted", nil)
		env.gh.setBranch(seg1.Branch, "different-head-1")
		env.gh.setBranch(seg2.Branch, seg2.Head)
		watcher, actor, _ := tickSubscribe(t, env, "main", 10)
		signal := actor.eventSignal()
		extErr := errors.New("extension failed")
		ext := &recordingTickExtension{err: extErr}
		env.svc.tickExtension = ext

		err := env.svc.TickNow(context.Background(), "main")
		if !errors.Is(err, extErr) {
			t.Fatalf("TickNow error = %v, want %v", err, extErr)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.TargetHead != "head-0" || row.NextBase != "head-0" || row.LastLandedHead != "head-0" || row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) || !row.Updated.Equal(env.now) {
			t.Errorf("committed target = %+v, want base change kept at %v", row, env.now)
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 0 {
			t.Errorf("open ids = %v, want both segments voided", ids)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 2 || events[0].Type != "segment_voided" || events[1].Type != "segment_voided" {
			t.Fatalf("committed events = %+v, want two segment_voided", events)
		}
		if events[0].SegmentID != seg1.ID || events[0].Reason != "branch_changed" || events[1].SegmentID != seg2.ID || events[1].Reason != "superseded" {
			t.Errorf("committed events = %+v, want branch_changed then superseded", events)
		}
		if received := watcher.snapshot(); len(received) != 2 || received[0].SegmentID != seg1.ID || received[1].SegmentID != seg2.ID || watcher.isClosed() {
			t.Errorf("watcher events=%+v closed=%v, want two delivered events", received, watcher.isClosed())
		}
		select {
		case <-signal:
		default:
			t.Error("event waiter was not woken before extension ran")
		}
		callsCount, states := ext.snapshot()
		if callsCount != 1 || len(states) != 1 {
			t.Fatalf("extension calls = %d states = %d, want 1", callsCount, len(states))
		}
		if len(states[0].Open) != 0 || states[0].Target.NextBase != "head-0" || !states[0].ObservedAt.Equal(env.now) {
			t.Errorf("extension state = %+v, want committed empty queue", states[0])
		}
	})
}

// TestTickExtensionRunsAfterCommit checks the tick extension runs outside the base transaction and observes committed state.
func TestTickExtensionRunsAfterCommit(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	ctx := context.Background()
	oldObserved := env.now.Add(-time.Hour)
	tickSeedTarget(t, env, "main", "head-0", oldObserved)
	seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
	checkPR := 103
	seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "checking", &checkPR)
	tickSeedRun(t, env, seg2.ID, 906)
	env.gh.setBranch(seg1.Branch, seg1.Head)
	env.gh.setBranch(seg2.Branch, seg2.Head)
	watcher, actor, _ := tickSubscribe(t, env, "main", 10)
	signal := actor.eventSignal()
	env.gh.setBranch("main", "new-head")

	var callbackRan bool
	var callbackBaseEvents []Event
	var callbackSignalClosed bool
	var callbackTarget targetRow
	var callbackRowFound bool
	var callbackRowErr error
	var callbackOpen []segmentRow
	var callbackOpenErr error
	var callbackActions []actionRow
	var callbackActionErr error
	var callbackTxErr error
	ext := &recordingTickExtension{}
	ext.callback = func(ctx context.Context, a *targetActor, st *tickState) error {
		callbackRan = true
		callbackBaseEvents = watcher.snapshot()
		select {
		case <-signal:
			callbackSignalClosed = true
		default:
		}
		callbackTarget, callbackRowFound, callbackRowErr = a.s.store.targetByKey(a.s.db, a.repo, a.target)
		callbackOpen, callbackOpenErr = a.s.store.openSegments(a.s.db, a.repo, a.target)
		callbackActionErr = a.s.db.Table("actions").Where("repo = ? AND target = ?", a.repo, a.target).Order("id ASC").Find(&callbackActions).Error
		_, callbackTxErr = a.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
			var voided int64
			if err := tx.Table("segments").Where("repo = ? AND target = ? AND state = ?", a.repo, a.target, "voided").Count(&voided).Error; err != nil {
				return err
			}
			if voided != 2 {
				return fmt.Errorf("visible voided segments = %d, want 2", voided)
			}
			b.Add(EventDraft{
				Type: "target_paused",
				At:   st.At,
				Payload: TargetPausedPayload{
					Target:        a.target,
					SchemaVersion: 1,
					Since:         st.At,
					Reason:        "extension",
					RequestedBy:   "tester",
				},
			})
			return nil
		})
		return callbackTxErr
	}
	env.svc.tickExtension = ext

	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow external change: %v", err)
	}
	if !callbackRan {
		t.Fatal("extension callback did not run")
	}
	if callbackRowErr != nil || !callbackRowFound || callbackOpenErr != nil || callbackActionErr != nil || callbackTxErr != nil {
		t.Fatalf("extension callback errors: row=%v found=%v open=%v actions=%v tx=%v", callbackRowErr, callbackRowFound, callbackOpenErr, callbackActionErr, callbackTxErr)
	}
	if callbackTarget.TargetHead != "new-head" || callbackTarget.LastLandedHead != "new-head" || callbackTarget.NextBase != "new-head" || callbackTarget.ObservedAt == nil || !callbackTarget.ObservedAt.Equal(env.now) {
		t.Errorf("committed target visible to extension = %+v", callbackTarget)
	}
	if len(callbackOpen) != 0 {
		t.Errorf("committed open segments visible to extension = %+v, want none", callbackOpen)
	}
	if len(callbackActions) != 2 || callbackActions[0].Kind != "close_check_request" || callbackActions[1].Kind != "cancel_run" {
		t.Errorf("committed actions visible to extension = %+v, want close_check_request and cancel_run", callbackActions)
	}
	if len(callbackBaseEvents) != 3 || callbackBaseEvents[0].Type != "segment_voided" || callbackBaseEvents[1].Type != "segment_voided" || callbackBaseEvents[2].Type != "target_changed_externally" {
		t.Errorf("base events delivered before extension = %+v, want two segment_voided then target_changed_externally", callbackBaseEvents)
	}
	if !callbackSignalClosed {
		t.Error("event waiter was not woken before extension ran")
	}
	calls, states := ext.snapshot()
	if calls != 1 || len(states) != 1 {
		t.Fatalf("extension calls = %d states = %d, want 1", calls, len(states))
	}
	if len(states[0].Open) != 0 || states[0].Target.NextBase != "new-head" || !states[0].ObservedAt.Equal(env.now) || !states[0].At.Equal(env.now) {
		t.Errorf("extension tick state = %+v", states[0])
	}
	events := tickEvents(t, env, "main")
	if len(events) != 4 || events[3].Type != "target_paused" || events[3].Reason != "extension" {
		t.Errorf("stored events = %+v, want base events plus extension event", events)
	}
	if received := watcher.snapshot(); len(received) != 4 || received[2].Type != "target_changed_externally" || received[3].Type != "target_paused" {
		t.Errorf("watcher events = %+v, want base events before extension event", received)
	}
}

// TestTickTargetMissingCleanupHook checks the target_missing cleanup hook runs after commit with the voided outcome.
func TestTickTargetMissingCleanupHook(t *testing.T) {
	t.Run("hook observes committed base after watcher close", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		ctx := context.Background()
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		checkPR := 107
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "checking", &checkPR)
		tickSeedRun(t, env, seg2.ID, 907)
		watcher, actor, _ := tickSubscribe(t, env, "main", 10)
		signal := actor.eventSignal()
		env.gh.removeBranch("main")

		var order []string
		hooks := &recordingVoidHooks{}
		hooks.onCall = func(kind, target string, segmentIDs, actionIDs []int64) {
			order = append(order, kind)
		}
		env.svc.voidSegmentHook = hooks
		env.svc.pendingActionHook = hooks
		var hookRan bool
		var hookBaseEvents []Event
		var hookWatcherClosed bool
		var hookSignalClosed bool
		var hookTarget targetRow
		var hookRowFound bool
		var hookRowErr error
		var hookOpen []segmentRow
		var hookOpenErr error
		var hookActions []actionRow
		var hookActionErr error
		cleanup := &recordingTargetMissingHook{}
		cleanup.callback = func(ctx context.Context, a *targetActor, st *tickState, outcome voidOutcome) error {
			hookRan = true
			order = append(order, "cleanup")
			hookBaseEvents = watcher.snapshot()
			hookWatcherClosed = watcher.isClosed()
			select {
			case <-signal:
				hookSignalClosed = true
			default:
			}
			hookTarget, hookRowFound, hookRowErr = a.s.store.targetByKey(a.s.db, a.repo, a.target)
			hookOpen, hookOpenErr = a.s.store.openSegments(a.s.db, a.repo, a.target)
			hookActionErr = a.s.db.Table("actions").Where("repo = ? AND target = ?", a.repo, a.target).Order("id ASC").Find(&hookActions).Error
			return nil
		}
		env.svc.targetMissingHook = cleanup
		ext := &recordingTickExtension{}
		ext.callback = func(ctx context.Context, a *targetActor, st *tickState) error {
			order = append(order, "extension")
			return nil
		}
		env.svc.tickExtension = ext

		if err := env.svc.TickNow(ctx, "main"); err != nil {
			t.Fatalf("TickNow missing target: %v", err)
		}
		if !hookRan {
			t.Fatal("target_missing cleanup hook did not run")
		}
		wantOrder := []string{"segments", "actions", "cleanup"}
		if len(order) != len(wantOrder) {
			t.Fatalf("hook order = %v, want %v", order, wantOrder)
		}
		for i := range wantOrder {
			if order[i] != wantOrder[i] {
				t.Errorf("hook order = %v, want %v", order, wantOrder)
			}
		}
		if hookRowErr != nil || !hookRowFound || hookOpenErr != nil || hookActionErr != nil {
			t.Fatalf("cleanup hook errors: row=%v found=%v open=%v actions=%v", hookRowErr, hookRowFound, hookOpenErr, hookActionErr)
		}
		if hookTarget.InvalidAt == nil || !hookTarget.InvalidAt.Equal(env.now) || hookTarget.TargetHead != "head-0" || hookTarget.NextBase != "head-0" {
			t.Errorf("committed target visible to cleanup hook = %+v", hookTarget)
		}
		if len(hookOpen) != 0 {
			t.Errorf("committed open segments visible to cleanup hook = %+v, want none", hookOpen)
		}
		if len(hookActions) != 2 || hookActions[0].Kind != "close_check_request" || hookActions[1].Kind != "cancel_run" || hookActions[1].Intent == "" {
			t.Errorf("committed actions visible to cleanup hook = %+v", hookActions)
		}
		if len(hookBaseEvents) != 3 || hookBaseEvents[0].Type != "segment_voided" || hookBaseEvents[1].Type != "segment_voided" || hookBaseEvents[2].Type != "target_missing" {
			t.Errorf("base events visible to cleanup hook = %+v, want two segment_voided then target_missing", hookBaseEvents)
		}
		if !hookWatcherClosed {
			t.Error("watcher was not closed before cleanup hook ran")
		}
		if !hookSignalClosed {
			t.Error("event waiter was not woken before cleanup hook ran")
		}

		calls, states, outcomes := cleanup.snapshot()
		if calls != 1 || len(states) != 1 || len(outcomes) != 1 {
			t.Fatalf("cleanup calls = %d states = %d outcomes = %d, want 1", calls, len(states), len(outcomes))
		}
		if states[0].Target.InvalidAt == nil || states[0].Target.NextBase != "head-0" || len(states[0].Open) != 0 || !states[0].At.Equal(env.now) || !states[0].ObservedAt.Equal(env.now) {
			t.Errorf("cleanup tick state = %+v", states[0])
		}
		if len(outcomes[0].VoidedSegments) != 2 || outcomes[0].VoidedSegments[0] != seg1.ID || outcomes[0].VoidedSegments[1] != seg2.ID {
			t.Errorf("cleanup outcome voided segments = %v, want [%d %d]", outcomes[0].VoidedSegments, seg1.ID, seg2.ID)
		}
		if len(outcomes[0].ActionIDs) != 2 || outcomes[0].ActionIDs[0] != hookActions[0].ID || outcomes[0].ActionIDs[1] != hookActions[1].ID {
			t.Errorf("cleanup outcome action IDs = %v, want %v", outcomes[0].ActionIDs, []int64{hookActions[0].ID, hookActions[1].ID})
		}
		hookCalls := hooks.snapshotCalls()
		if len(hookCalls) != 2 || hookCalls[0].Kind != "segments" || hookCalls[1].Kind != "actions" {
			t.Fatalf("void hook calls = %+v, want segments then actions", hookCalls)
		}
		if len(hookCalls[0].SegmentIDs) != 2 || hookCalls[0].SegmentIDs[0] != seg1.ID || hookCalls[0].SegmentIDs[1] != seg2.ID {
			t.Errorf("segments hook IDs = %v, want [%d %d]", hookCalls[0].SegmentIDs, seg1.ID, seg2.ID)
		}
		if len(hookCalls[1].ActionIDs) != 2 || hookCalls[1].ActionIDs[0] != hookActions[0].ID || hookCalls[1].ActionIDs[1] != hookActions[1].ID {
			t.Errorf("actions hook IDs = %v, want %v", hookCalls[1].ActionIDs, []int64{hookActions[0].ID, hookActions[1].ID})
		}
		if extCalls, _ := ext.snapshot(); extCalls != 0 {
			t.Errorf("extension called %d times on missing target, want 0", extCalls)
		}
		if row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main"); err != nil || !found || row.InvalidAt == nil || !row.InvalidAt.Equal(env.now) {
			t.Errorf("committed target after missing = %+v found=%v err=%v", row, found, err)
		}
		if _, ok := env.svc.actorByTarget("main"); ok {
			t.Error("target actor still registered after target_missing cleanup")
		}
	})

	t.Run("hook error does not roll back missing target state", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		checkPR := 108
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "checking", &checkPR)
		tickSeedRun(t, env, seg1.ID, 908)
		watcher, _, _ := tickSubscribe(t, env, "main", 10)
		env.gh.removeBranch("main")
		hookErr := errors.New("cleanup failed")
		var seenInvalid bool
		cleanup := &recordingTargetMissingHook{err: hookErr}
		cleanup.callback = func(ctx context.Context, a *targetActor, st *tickState, outcome voidOutcome) error {
			row, found, err := a.s.store.targetByKey(a.s.db, a.repo, a.target)
			seenInvalid = err == nil && found && row.InvalidAt != nil
			return nil
		}
		env.svc.targetMissingHook = cleanup
		env.svc.pendingActionHook = nil

		err := env.svc.TickNow(context.Background(), "main")
		if !errors.Is(err, hookErr) {
			t.Fatalf("TickNow error = %v, want %v", err, hookErr)
		}
		if !seenInvalid {
			t.Error("cleanup hook could not observe committed invalid_at")
		}
		row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil || !found || row.InvalidAt == nil || !row.InvalidAt.Equal(env.now) {
			t.Errorf("committed target = %+v found=%v err=%v", row, found, err)
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 0 {
			t.Errorf("open segments = %v, want none", ids)
		}
		seg, found, err := env.svc.store.segmentByID(env.db, seg1.ID)
		if err != nil || !found || seg.State != "voided" || seg.Ended == nil || !seg.Ended.Equal(env.now) {
			t.Errorf("committed segment = %+v found=%v err=%v", seg, found, err)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 2 || events[0].Type != "segment_voided" || events[1].Type != "target_missing" {
			t.Errorf("committed events = %+v, want segment_voided then target_missing", events)
		}
		if received := watcher.snapshot(); len(received) != 2 || !watcher.isClosed() {
			t.Errorf("watcher events=%+v closed=%v, want two events and closed", received, watcher.isClosed())
		}
		if actions := tickActions(t, env, "main"); len(actions) != 2 || actions[0].Status != "pending" || actions[1].Status != "pending" {
			t.Errorf("committed actions = %+v, want two pending actions", actions)
		}
		if _, ok := env.svc.actorByTarget("main"); ok {
			t.Error("target actor still registered after cleanup hook error")
		}
	})

	t.Run("empty queue invokes cleanup hook", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		tickSeedTarget(t, env, "main", "head-0", env.now.Add(-time.Hour))
		env.gh.removeBranch("main")
		cleanup := &recordingTargetMissingHook{}
		env.svc.targetMissingHook = cleanup
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow missing target: %v", err)
		}
		calls, states, outcomes := cleanup.snapshot()
		if calls != 1 || len(states) != 1 || len(outcomes) != 1 {
			t.Fatalf("cleanup calls = %d states = %d outcomes = %d, want 1", calls, len(states), len(outcomes))
		}
		if len(outcomes[0].VoidedSegments) != 0 || len(outcomes[0].ActionIDs) != 0 {
			t.Errorf("empty cleanup outcome = %+v, want empty", outcomes[0])
		}
		if states[0].Target.InvalidAt == nil {
			t.Errorf("cleanup state invalid_at = %v, want set", states[0].Target.InvalidAt)
		}
	})
}

// TestTickVoidHooksRunAfterCommit checks void hooks run after commit with committed events and state.
func TestTickVoidHooksRunAfterCommit(t *testing.T) {
	t.Run("target changed hooks observe committed state", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		checkPR := 109
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "checking", &checkPR)
		tickSeedRun(t, env, seg2.ID, 909)
		env.gh.setBranch(seg1.Branch, seg1.Head)
		env.gh.setBranch(seg2.Branch, seg2.Head)
		watcher, _, _ := tickSubscribe(t, env, "main", 10)
		env.gh.setBranch("main", "new-head")

		var obs []string
		var errs []error
		var hookActions []actionRow
		hooks := &recordingVoidHooks{}
		hooks.onCall = func(kind, target string, segmentIDs, actionIDs []int64) {
			obs = append(obs, kind)
			if target != "main" {
				errs = append(errs, fmt.Errorf("hook target = %q, want main", target))
			}
			if got := watcher.snapshot(); len(got) != 3 || got[2].Type != "target_changed_externally" {
				errs = append(errs, fmt.Errorf("watcher events at %s hook = %+v, want three base events", kind, got))
			}
			row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
			if err != nil || !found || row.TargetHead != "new-head" || row.LastLandedHead != "new-head" || row.NextBase != "new-head" {
				errs = append(errs, fmt.Errorf("target at %s hook = %+v found=%v err=%v", kind, row, found, err))
			}
			open, err := env.svc.store.openSegments(env.db, env.repo, "main")
			if err != nil || len(open) != 0 {
				errs = append(errs, fmt.Errorf("open segments at %s hook = %+v err=%v", kind, open, err))
			}
			var actions []actionRow
			if err := env.db.Table("actions").Where("repo = ? AND target = ?", env.repo, "main").Order("id ASC").Find(&actions).Error; err != nil {
				errs = append(errs, err)
			} else if len(actions) != 2 {
				errs = append(errs, fmt.Errorf("actions at %s hook = %d, want 2", kind, len(actions)))
			} else if kind == "actions" {
				hookActions = actions
				if len(actionIDs) != 2 || actionIDs[0] != actions[0].ID || actionIDs[1] != actions[1].ID {
					errs = append(errs, fmt.Errorf("action hook IDs = %v, want [%d %d]", actionIDs, actions[0].ID, actions[1].ID))
				}
			} else if len(segmentIDs) != 2 || segmentIDs[0] != seg1.ID || segmentIDs[1] != seg2.ID {
				errs = append(errs, fmt.Errorf("segment hook IDs = %v, want [%d %d]", segmentIDs, seg1.ID, seg2.ID))
			}
		}
		env.svc.voidSegmentHook = hooks
		env.svc.pendingActionHook = hooks

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow external change: %v", err)
		}
		if len(errs) != 0 {
			t.Errorf("hook observations: %v", errs)
		}
		if len(obs) != 2 || obs[0] != "segments" || obs[1] != "actions" {
			t.Errorf("hook order = %v, want [segments actions]", obs)
		}
		if len(hookActions) != 2 || hookActions[0].Kind != "close_check_request" || hookActions[1].Kind != "cancel_run" {
			t.Errorf("hook saw actions = %+v", hookActions)
		}
		calls := hooks.snapshotCalls()
		if len(calls) != 2 || len(calls[0].SegmentIDs) != 2 || len(calls[1].ActionIDs) != 2 {
			t.Errorf("recorded hook calls = %+v", calls)
		}
	})

	t.Run("branch changed hooks run before extension", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		checkPR := 110
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "checking", &checkPR)
		tickSeedRun(t, env, seg2.ID, 910)
		env.gh.setBranch(seg1.Branch, "different-head-1")
		env.gh.setBranch(seg2.Branch, seg2.Head)
		watcher, _, _ := tickSubscribe(t, env, "main", 10)

		var order []string
		var errs []error
		hooks := &recordingVoidHooks{}
		hooks.onCall = func(kind, target string, segmentIDs, actionIDs []int64) {
			order = append(order, kind)
			if got := watcher.snapshot(); len(got) != 2 {
				errs = append(errs, fmt.Errorf("watcher events at %s hook = %d, want 2", kind, len(got)))
			}
			row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
			if err != nil || !found || row.TargetHead != "head-0" || row.LastLandedHead != "head-0" || row.NextBase != "head-0" {
				errs = append(errs, fmt.Errorf("target at %s hook = %+v found=%v err=%v", kind, row, found, err))
			}
			open, err := env.svc.store.openSegments(env.db, env.repo, "main")
			if err != nil || len(open) != 0 {
				errs = append(errs, fmt.Errorf("open segments at %s hook = %+v err=%v", kind, open, err))
			}
			if kind == "segments" && (len(segmentIDs) != 2 || segmentIDs[0] != seg1.ID || segmentIDs[1] != seg2.ID) {
				errs = append(errs, fmt.Errorf("segment hook IDs = %v", segmentIDs))
			}
			if kind == "actions" && len(actionIDs) != 2 {
				errs = append(errs, fmt.Errorf("action hook IDs = %v, want 2", actionIDs))
			}
		}
		env.svc.voidSegmentHook = hooks
		env.svc.pendingActionHook = hooks
		ext := &recordingTickExtension{}
		ext.callback = func(ctx context.Context, a *targetActor, st *tickState) error {
			order = append(order, "extension")
			if len(st.Open) != 0 || st.Target.NextBase != "head-0" {
				errs = append(errs, fmt.Errorf("extension state = %+v", st))
			}
			return nil
		}
		env.svc.tickExtension = ext

		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow branch change: %v", err)
		}
		if len(errs) != 0 {
			t.Errorf("hook/extension observations: %v", errs)
		}
		want := []string{"segments", "actions", "extension"}
		if len(order) != len(want) {
			t.Fatalf("order = %v, want %v", order, want)
		}
		for i := range want {
			if order[i] != want[i] {
				t.Errorf("order = %v, want %v", order, want)
			}
		}
	})

	t.Run("hook error is returned without rolling back", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		checkPR := 111
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "checking", &checkPR)
		tickSeedRun(t, env, seg2.ID, 911)
		env.gh.setBranch(seg1.Branch, seg1.Head)
		env.gh.setBranch(seg2.Branch, seg2.Head)
		env.gh.setBranch("main", "new-head")
		watcher, _, _ := tickSubscribe(t, env, "main", 10)
		hookErr := errors.New("segments hook failed")
		hooks := &recordingVoidHooks{segmentErr: hookErr}
		env.svc.voidSegmentHook = hooks
		env.svc.pendingActionHook = hooks

		err := env.svc.TickNow(context.Background(), "main")
		if !errors.Is(err, hookErr) {
			t.Fatalf("TickNow error = %v, want %v", err, hookErr)
		}
		row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil || !found || row.TargetHead != "new-head" || row.LastLandedHead != "new-head" || row.NextBase != "new-head" {
			t.Errorf("committed target = %+v found=%v err=%v", row, found, err)
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 0 {
			t.Errorf("open segments = %v, want none", ids)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 3 || events[2].Type != "target_changed_externally" {
			t.Errorf("committed events = %+v, want three base events", events)
		}
		if actions := tickActions(t, env, "main"); len(actions) != 2 {
			t.Errorf("committed actions = %d, want 2", len(actions))
		}
		if received := watcher.snapshot(); len(received) != 3 || watcher.isClosed() {
			t.Errorf("watcher events=%+v closed=%v, want three delivered events", received, watcher.isClosed())
		}
		calls := hooks.snapshotCalls()
		if len(calls) != 2 || calls[0].Kind != "segments" || calls[1].Kind != "actions" {
			t.Errorf("hook calls after first error = %+v, want both segments and actions", calls)
		}
	})
}

// TestTickHooksRunWithInternalContextWhenCanceledDuringCommit checks post-commit hooks still run uncanceled against committed state after request cancellation.
func TestTickHooksRunWithInternalContextWhenCanceledDuringCommit(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	tickSeedTarget(t, env, "main", "head-0", env.now.Add(-time.Hour))
	checkPR := 112
	seg := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "checking", &checkPR)
	tickSeedRun(t, env, seg.ID, 912)
	env.gh.setBranch(seg.Branch, seg.Head)
	env.gh.setBranch("main", "new-head")

	ctx := context.Background()
	env.svc.mu.Lock()
	serviceCancel := env.svc.workCancel
	env.svc.mu.Unlock()
	if serviceCancel == nil {
		t.Fatal("service work cancel is nil after Start")
	}
	var cancelOnce sync.Once
	if err := env.db.Callback().Create().Before("gorm:create").Register("test:cancel_during_tick_commit", func(tx *gorm.DB) {
		cancelOnce.Do(serviceCancel)
	}); err != nil {
		t.Fatalf("registering cancel callback: %v", err)
	}

	type hookObservation struct {
		kind       string
		ctxErr     error
		nextBase   string
		openCount  int
		eventTypes []string
		err        error
	}
	observations := make(chan hookObservation, 4)
	hooks := &recordingVoidHooks{}
	hooks.onCtxCall = func(hctx context.Context, kind, target string, segmentIDs, actionIDs []int64) {
		obs := hookObservation{kind: kind, ctxErr: hctx.Err()}
		row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil || !found {
			obs.err = fmt.Errorf("loading committed target: found=%v err=%v", found, err)
		} else {
			obs.nextBase = row.NextBase
		}
		open, err := env.svc.store.openSegments(env.db, env.repo, "main")
		if err != nil {
			obs.err = errors.Join(obs.err, err)
		} else {
			obs.openCount = len(open)
		}
		events, err := env.svc.store.eventsAfter(env.db, env.repo, "main", 0, 0, 0)
		if err != nil {
			obs.err = errors.Join(obs.err, err)
		} else {
			for _, event := range events {
				obs.eventTypes = append(obs.eventTypes, event.Type)
			}
		}
		observations <- obs
	}
	env.svc.voidSegmentHook = hooks
	env.svc.pendingActionHook = hooks

	tickDone := make(chan error, 1)
	go func() {
		tickDone <- env.svc.TickNow(ctx, "main")
	}()
	var got []hookObservation
	for len(got) < 2 {
		select {
		case obs := <-observations:
			got = append(got, obs)
		case <-time.After(testHangTimeout):
			serviceCancel()
			t.Fatalf("hooks did not run twice after canceled commit, got %d observations", len(got))
		}
	}
	select {
	case <-tickDone:
	case <-time.After(testHangTimeout):
		t.Fatal("TickNow did not return after canceled commit")
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after canceled commit: %v", err)
	}
	if calls := hooks.snapshotCalls(); len(calls) != 2 {
		t.Errorf("hook calls = %+v, want exactly segments then actions", calls)
	}
	for i, obs := range got {
		if obs.ctxErr != nil {
			t.Errorf("hook %d (%s) context error = %v, want nil", i, obs.kind, obs.ctxErr)
		}
		if obs.err != nil {
			t.Errorf("hook %d (%s) observation error: %v", i, obs.kind, obs.err)
		}
		if obs.nextBase != "new-head" {
			t.Errorf("hook %d (%s) observed next_base = %q, want new-head", i, obs.kind, obs.nextBase)
		}
		if obs.openCount != 0 {
			t.Errorf("hook %d (%s) observed %d open segments, want 0", i, obs.kind, obs.openCount)
		}
		if len(obs.eventTypes) != 2 || obs.eventTypes[0] != "segment_voided" || obs.eventTypes[1] != "target_changed_externally" {
			t.Errorf("hook %d (%s) observed events = %v, want [segment_voided target_changed_externally]", i, obs.kind, obs.eventTypes)
		}
	}
	if len(got) != 2 || got[0].kind != "segments" || got[1].kind != "actions" {
		t.Errorf("hook order = %+v, want segments then actions", got)
	}
}

// TestTickGitHubReadErrorsKeepState checks GitHub read errors during tick leave state unchanged and return mapped problems.
func TestTickGitHubReadErrorsKeepState(t *testing.T) {
	t.Run("target head error maps and keeps state", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		env.gh.setBranch(seg.Branch, seg.Head)
		watcher, _, _ := tickSubscribe(t, env, "main", 10)
		ext := &recordingTickExtension{}
		env.svc.tickExtension = ext
		env.gh.setBranchError("main", &github.Error{Kind: github.GitHub, Status: 500, Message: "upstream boom"})

		err := env.svc.TickNow(context.Background(), "main")
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:github-error" || status != 502 {
			t.Errorf("problem = %s/%d, want github-error/502", code, status)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.TargetHead != "head-0" || row.NextBase != "head-0" || row.LastLandedHead != "head-0" || row.ObservedAt == nil || !row.ObservedAt.Equal(oldObserved) || !row.Updated.Equal(oldObserved) {
			t.Errorf("target changed on target head error: %+v", row)
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 1 || ids[0] != seg.ID {
			t.Errorf("open ids = %v, want [%d]", ids, seg.ID)
		}
		if events := tickEvents(t, env, "main"); len(events) != 0 {
			t.Errorf("events = %+v", events)
		}
		if calls := env.gh.branchHeadCalls(); len(calls) != 1 || calls[0] != "main" {
			t.Errorf("BranchHead calls = %v, want [main]", calls)
		}
		if received := watcher.snapshot(); len(received) != 0 || watcher.isClosed() {
			t.Errorf("watcher events=%+v closed=%v", received, watcher.isClosed())
		}
		if calls, _ := ext.snapshot(); calls != 0 {
			t.Errorf("extension called %d times", calls)
		}
	})

	t.Run("branch head error maps and keeps state", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg1 := tickSeedSegment(t, env, "main", "train/main/1", "seg-head-1", "accepted", nil)
		seg2 := tickSeedSegment(t, env, "main", "train/main/2", "seg-head-2", "checking", nil)
		env.gh.setBranch(seg1.Branch, seg1.Head)
		env.gh.setBranchError(seg2.Branch, &github.Error{Kind: github.Auth, Status: 401, Message: "bad credentials"})
		watcher, _, _ := tickSubscribe(t, env, "main", 10)
		ext := &recordingTickExtension{}
		env.svc.tickExtension = ext

		err := env.svc.TickNow(context.Background(), "main")
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:auth-error" || status != 502 {
			t.Errorf("problem = %s/%d, want auth-error/502", code, status)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.NextBase != "head-0" || row.ObservedAt == nil || !row.ObservedAt.Equal(oldObserved) || !row.Updated.Equal(oldObserved) {
			t.Errorf("target changed on branch head error: %+v", row)
		}
		if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 2 {
			t.Errorf("open ids = %v, want both segments", ids)
		}
		if events := tickEvents(t, env, "main"); len(events) != 0 {
			t.Errorf("events = %+v", events)
		}
		if calls := env.gh.branchHeadCalls(); len(calls) != 3 {
			t.Errorf("BranchHead calls = %v, want three reads", calls)
		}
		if received := watcher.snapshot(); len(received) != 0 || watcher.isClosed() {
			t.Errorf("watcher events=%+v closed=%v", received, watcher.isClosed())
		}
		if calls, _ := ext.snapshot(); calls != 0 {
			t.Errorf("extension called %d times", calls)
		}
	})
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestTickPeriodicFailureLogsAndRetries checks periodic tick failures are logged and retried on the next tick.
func TestTickPeriodicFailureLogsAndRetries(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "periodic-head")
	})
	logs := &syncBuffer{}
	env.svc.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	env.start(t)

	firstCall := make(chan struct{})
	secondCall := make(chan struct{})
	var calls int
	var mu sync.Mutex
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch != "main" {
			return "", nil, false
		}
		mu.Lock()
		calls++
		call := calls
		mu.Unlock()
		if call == 1 {
			close(firstCall)
			return "", &github.Error{Kind: github.GitHub, Status: 500, Message: "transient failure"}, true
		}
		if call == 2 {
			close(secondCall)
			return "periodic-head", nil, true
		}
		return "periodic-head", nil, true
	})

	waitForClockTimerCount(t, env.clk, 3)
	env.clk.Advance(env.cfg.PollInterval)
	select {
	case <-firstCall:
	case <-time.After(testHangTimeout):
		t.Fatal("periodic tick did not call BranchHead")
	}
	waitForClockTimerCount(t, env.clk, 3)
	row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
	if row.TargetHead != "" || row.ObservedAt != nil || row.InvalidAt != nil {
		t.Errorf("failed periodic tick changed target: %+v", row)
	}
	if !bytes.Contains([]byte(logs.String()), []byte("train target tick failed")) {
		t.Errorf("failure was not logged: %q", logs.String())
	}
	if events := tickEvents(t, env, "main"); len(events) != 0 {
		t.Errorf("failed periodic tick appended events: %+v", events)
	}

	env.clk.Advance(env.cfg.PollInterval)
	select {
	case <-secondCall:
	case <-time.After(testHangTimeout):
		t.Fatal("periodic retry did not call BranchHead")
	}
	waitForClockTimerCount(t, env.clk, 3)
	row, _, _ = env.svc.store.targetByKey(env.db, env.repo, "main")
	wantObserved := supportTestTime.Add(2 * env.cfg.PollInterval)
	if row.TargetHead != "periodic-head" || row.NextBase != "periodic-head" || row.LastLandedHead != "periodic-head" {
		t.Errorf("retried tick baseline = %+v", row)
	}
	if row.ObservedAt == nil || !row.ObservedAt.Equal(wantObserved) {
		t.Errorf("observed_at = %v, want %v", row.ObservedAt, wantObserved)
	}
	if events := tickEvents(t, env, "main"); len(events) != 0 {
		t.Errorf("periodic init appended events: %+v", events)
	}
}

// TestTickEventTimesSampledAtCommit checks target and branch event timestamps use the commit clock while observed_at stays tick start.
func TestTickEventTimesSampledAtCommit(t *testing.T) {
	const advance = time.Minute
	t.Run("branch head advanced during read", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg := tickSeedSegment(t, env, "main", "train/main/time-branch", "seg-head-time", "accepted", nil)
		env.gh.setBranch(seg.Branch, seg.Head)
		env.svc.tickExtension = &recordingTickExtension{}
		commitAt := env.now.Add(advance)
		var advanced sync.Once
		env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
			if branch == seg.Branch {
				advanced.Do(func() { env.clk.Advance(advance) })
				return "changed-head", nil, true
			}
			return "", nil, false
		})
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) {
			t.Errorf("observed_at = %v, want tick start %v", row.ObservedAt, env.now)
		}
		if !row.Updated.Equal(commitAt) {
			t.Errorf("updated = %v, want commit time %v", row.Updated, commitAt)
		}
		got, found, err := env.svc.store.segmentByID(env.db, seg.ID)
		if err != nil || !found {
			t.Fatalf("loading segment %d: found=%v err=%v", seg.ID, found, err)
		}
		if got.State != "voided" || got.Ended == nil || !got.Ended.Equal(commitAt) {
			t.Errorf("segment = state %q ended %v, want voided at %v", got.State, got.Ended, commitAt)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 1 || events[0].Type != "segment_voided" || !events[0].At.Equal(commitAt) {
			t.Errorf("events = %+v, want segment_voided at %v", events, commitAt)
		}
	})

	t.Run("target head externally changed during read", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		seg := tickSeedSegment(t, env, "main", "train/main/time-external", "seg-head-ext", "accepted", nil)
		env.gh.setBranch(seg.Branch, seg.Head)
		env.svc.tickExtension = &recordingTickExtension{}
		commitAt := env.now.Add(advance)
		var advanced sync.Once
		env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
			if branch == "main" {
				advanced.Do(func() { env.clk.Advance(advance) })
				return "new-head", nil, true
			}
			return "", nil, false
		})
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) {
			t.Errorf("observed_at = %v, want tick start %v", row.ObservedAt, env.now)
		}
		if !row.Updated.Equal(commitAt) {
			t.Errorf("updated = %v, want commit time %v", row.Updated, commitAt)
		}
		got, found, err := env.svc.store.segmentByID(env.db, seg.ID)
		if err != nil || !found {
			t.Fatalf("loading segment %d: found=%v err=%v", seg.ID, found, err)
		}
		if got.State != "voided" || got.Ended == nil || !got.Ended.Equal(commitAt) {
			t.Errorf("segment = state %q ended %v, want voided at %v", got.State, got.Ended, commitAt)
		}
		events := tickEvents(t, env, "main")
		wantTypes := []string{"segment_voided", "target_changed_externally"}
		if len(events) != len(wantTypes) {
			t.Fatalf("events = %+v, want %v", events, wantTypes)
		}
		for i, want := range wantTypes {
			if events[i].Type != want || !events[i].At.Equal(commitAt) {
				t.Errorf("event %d = type %q at %v, want %q at %v", i, events[i].Type, events[i].At, want, commitAt)
			}
		}
	})

	t.Run("target head branch missing during read", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		oldObserved := env.now.Add(-time.Hour)
		tickSeedTarget(t, env, "main", "head-0", oldObserved)
		env.svc.tickExtension = &recordingTickExtension{}
		commitAt := env.now.Add(advance)
		var advanced sync.Once
		env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
			if branch == "main" {
				advanced.Do(func() { env.clk.Advance(advance) })
				return "", &github.Error{Kind: github.NotFound, Status: 404, Message: "branch main not found"}, true
			}
			return "", nil, false
		})
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow: %v", err)
		}
		row, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if row.InvalidAt == nil || !row.InvalidAt.Equal(commitAt) {
			t.Errorf("invalid_at = %v, want commit time %v", row.InvalidAt, commitAt)
		}
		if !row.Updated.Equal(commitAt) {
			t.Errorf("updated = %v, want commit time %v", row.Updated, commitAt)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(oldObserved) {
			t.Errorf("observed_at = %v, want unchanged %v", row.ObservedAt, oldObserved)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 1 || events[0].Type != "target_missing" || !events[0].At.Equal(commitAt) {
			t.Errorf("events = %+v, want target_missing at %v", events, commitAt)
		}
	})
}
