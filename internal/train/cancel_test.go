package train

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

type cancelSegmentSpec struct {
	State   string
	CheckPR *int
}

func cancelIntPtr(value int) *int {
	return &value
}

func cancelInsertSegment(t *testing.T, env *actorTestEnv, row segmentRow) segmentRow {
	t.Helper()
	if err := env.svc.store.insertSegment(env.db, &row); err != nil {
		t.Fatalf("inserting segment %s: %v", row.Branch, err)
	}
	return row
}

func cancelSeedQueue(t *testing.T, env *actorTestEnv, targetHead string, specs []cancelSegmentSpec) (targetRow, []segmentRow) {
	t.Helper()
	tickSeedTarget(t, env, "main", targetHead, env.now)
	rows := make([]segmentRow, 0, len(specs))
	base := targetHead
	for i, spec := range specs {
		acceptedAt := env.now.Add(time.Duration(i) * time.Minute)
		row := segmentRow{
			Repo:        env.repo,
			Target:      "main",
			Branch:      fmt.Sprintf("train/main/20261214-%06d", i+1),
			Kind:        "segment",
			Base:        base,
			Head:        fmt.Sprintf("%040x", i+1),
			Tag:         fmt.Sprintf("tag-%d", i+1),
			RequestedBy: fmt.Sprintf("session-%d", i+1),
			State:       spec.State,
			CheckPR:     spec.CheckPR,
			AcceptedAt:  acceptedAt,
		}
		if spec.State == "failed" {
			row.FailedAt = supportTimePtr(acceptedAt)
		}
		row = cancelInsertSegment(t, env, row)
		rows = append(rows, row)
		base = row.Head
	}
	updated, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading seeded target: found=%v err=%v", found, err)
	}
	updated.NextBase = base
	if err := env.svc.store.updateTarget(env.db, updated); err != nil {
		t.Fatalf("updating seeded target next_base: %v", err)
	}
	return updated, rows
}

func cancelSeedRun(t *testing.T, env *actorTestEnv, segmentID, runID int64, ended bool) runRow {
	t.Helper()
	row := runRow{
		SegmentID:   segmentID,
		GitHubRunID: runID,
		RunAttempt:  1,
		URL:         fmt.Sprintf("https://example.test/runs/%d", runID),
		Started:     supportTimePtr(env.now.Add(-time.Minute)),
	}
	if ended {
		endedAt := env.now.Add(-30 * time.Second)
		row.Ended = &endedAt
		row.Verdict = "passed"
	}
	supportInsertRun(t, env.db, env.svc.store, &row)
	return row
}

func cancelProblem(t *testing.T, err error) *problem.Error {
	t.Helper()
	if err == nil {
		t.Fatal("expected a problem error, got nil")
	}
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("error %#v is not *problem.Error", err)
	}
	return perr
}

func cancelAssertProblem(t *testing.T, err error, wantType string, wantStatus int, wantTitle, wantDetail string) {
	t.Helper()
	perr := cancelProblem(t, err)
	if perr.Type != wantType || perr.Status != wantStatus {
		t.Errorf("problem type/status = %q/%d, want %q/%d", perr.Type, perr.Status, wantType, wantStatus)
	}
	if wantTitle != "" && perr.Title != wantTitle {
		t.Errorf("problem title = %q, want %q", perr.Title, wantTitle)
	}
	if wantDetail != "" && perr.Detail != wantDetail {
		t.Errorf("problem detail = %q, want %q", perr.Detail, wantDetail)
	}
}

func cancelTimePtrEqual(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}

func cancelIntPtrEqual(a, b *int) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func cancelAssertSegmentUnchanged(t *testing.T, got, want segmentRow) {
	t.Helper()
	if got.State != want.State || got.Why != want.Why || got.Branch != want.Branch || got.Head != want.Head || got.Base != want.Base || got.Kind != want.Kind {
		t.Errorf("segment %d changed: got state=%q why=%q branch=%q head=%q base=%q kind=%q, want %q/%q/%q/%q/%q/%q",
			want.ID, got.State, got.Why, got.Branch, got.Head, got.Base, got.Kind,
			want.State, want.Why, want.Branch, want.Head, want.Base, want.Kind)
	}
	if !cancelTimePtrEqual(got.Ended, want.Ended) {
		t.Errorf("segment %d ended = %v, want %v", want.ID, got.Ended, want.Ended)
	}
	if !cancelTimePtrEqual(got.FailedAt, want.FailedAt) {
		t.Errorf("segment %d failed_at = %v, want %v", want.ID, got.FailedAt, want.FailedAt)
	}
	if !got.AcceptedAt.Equal(want.AcceptedAt) {
		t.Errorf("segment %d accepted_at = %v, want %v", want.ID, got.AcceptedAt, want.AcceptedAt)
	}
	if !cancelIntPtrEqual(got.CheckPR, want.CheckPR) {
		t.Errorf("segment %d check_pr = %v, want %v", want.ID, got.CheckPR, want.CheckPR)
	}
}

func cancelAssertTargetUnchanged(t *testing.T, got, want targetRow) {
	t.Helper()
	if got.TargetHead != want.TargetHead || got.NextBase != want.NextBase || got.LastLandedHead != want.LastLandedHead || got.LastCursor != want.LastCursor {
		t.Errorf("target heads/cursor changed: got %q/%q/%q/%d, want %q/%q/%q/%d",
			got.TargetHead, got.NextBase, got.LastLandedHead, got.LastCursor,
			want.TargetHead, want.NextBase, want.LastLandedHead, want.LastCursor)
	}
	if !cancelTimePtrEqual(got.InvalidAt, want.InvalidAt) || !cancelTimePtrEqual(got.ObservedAt, want.ObservedAt) {
		t.Errorf("target timestamps changed: invalid_at=%v observed_at=%v, want %v/%v",
			got.InvalidAt, got.ObservedAt, want.InvalidAt, want.ObservedAt)
	}
	if !got.Updated.Equal(want.Updated) {
		t.Errorf("target updated = %v, want %v", got.Updated, want.Updated)
	}
}

func cancelTableCount(t *testing.T, db *gorm.DB, table string) int64 {
	t.Helper()
	var count int64
	if err := db.Table(table).Count(&count).Error; err != nil {
		t.Fatalf("counting %s: %v", table, err)
	}
	return count
}

func cancelWatchEventIDs(events []Event) []int64 {
	ids := make([]int64, 0, len(events))
	for _, event := range events {
		ids = append(ids, event.ID)
	}
	return ids
}

// TestCancelRequestValidation checks invalid cancellation requests and missing segments are refused without changing state.
func TestCancelRequestValidation(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.start(t)
	_, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{{State: "accepted"}})
	seg := segs[0]
	beforeTarget, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	watcher, actor, _ := tickSubscribe(t, env, "main", 10)
	signal := actor.eventSignal()

	cases := []struct {
		name       string
		in         CancelRequest
		wantTitle  string
		wantDetail string
	}{
		{
			name:       "missing requested_by",
			in:         CancelRequest{ID: seg.ID, Reason: "withdraw"},
			wantDetail: "requested_by is required",
		},
		{
			name:       "blank requested_by",
			in:         CancelRequest{ID: seg.ID, Reason: "withdraw", RequestedBy: "   "},
			wantDetail: "requested_by is required",
		},
		{
			name:       "requested_by too long",
			in:         CancelRequest{ID: seg.ID, Reason: "withdraw", RequestedBy: strings.Repeat("u", 1025)},
			wantDetail: "requested_by must be at most 1024 bytes",
		},
		{
			name:       "reason too long",
			in:         CancelRequest{ID: seg.ID, RequestedBy: "engineer/session-b", Reason: strings.Repeat("x", 1025)},
			wantDetail: "reason must be at most 1024 bytes",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := env.svc.Cancel(context.Background(), tc.in)
			if err == nil {
				t.Fatalf("Cancel succeeded with response %+v", resp)
			}
			cancelAssertProblem(t, err, "urn:merge-train:invalid-request", 400, "invalid request", tc.wantDetail)
		})
	}

	t.Run("missing segment", func(t *testing.T) {
		resp, err := env.svc.Cancel(context.Background(), CancelRequest{
			ID:          9999,
			Reason:      "withdraw",
			RequestedBy: "engineer/session-b",
		})
		if err == nil {
			t.Fatalf("Cancel on missing segment succeeded with response %+v", resp)
		}
		perr := cancelProblem(t, err)
		if perr.Type != "urn:merge-train:not-found" || perr.Status != 404 || perr.Title != "segment not found" || perr.Detail != "" {
			t.Errorf("missing segment problem = type:%q status:%d title:%q detail:%q", perr.Type, perr.Status, perr.Title, perr.Detail)
		}
	})

	gotSeg, found, err := env.svc.store.segmentByID(env.db, seg.ID)
	if err != nil || !found {
		t.Fatalf("loading segment after failures: found=%v err=%v", found, err)
	}
	cancelAssertSegmentUnchanged(t, gotSeg, seg)
	gotTarget, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after failures: found=%v err=%v", found, err)
	}
	cancelAssertTargetUnchanged(t, gotTarget, beforeTarget)
	if count := cancelTableCount(t, env.db, "events"); count != 0 {
		t.Errorf("events after rejected requests = %d, want 0", count)
	}
	if count := cancelTableCount(t, env.db, "actions"); count != 0 {
		t.Errorf("actions after rejected requests = %d, want 0", count)
	}
	if ids := tickOpenSegmentIDs(t, env, "main"); !reflect.DeepEqual(ids, []int64{seg.ID}) {
		t.Errorf("open segments after rejected requests = %v, want [%d]", ids, seg.ID)
	}
	if received := watcher.snapshot(); len(received) != 0 {
		t.Errorf("watcher received %d events on rejected requests, want 0", len(received))
	}
	select {
	case <-signal:
		t.Error("event waiter was woken by rejected requests")
	default:
	}
}

// TestCancelReasonBoundaries checks empty, 1024-byte and oversized cancellation reasons.
func TestCancelReasonBoundaries(t *testing.T) {
	cases := []struct {
		name       string
		reason     string
		wantAccept bool
	}{
		{"empty reason is allowed", "", true},
		{"1024 byte reason is accepted", strings.Repeat("x", 1024), true},
		{"1025 byte reason is rejected", strings.Repeat("y", 1025), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newActorTestEnv(t, nil)
			env.start(t)
			target, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{{State: "accepted"}})
			seg := segs[0]
			const requestedBy = "engineer/session-b"
			resp, err := env.svc.Cancel(context.Background(), CancelRequest{
				ID:          seg.ID,
				Reason:      tc.reason,
				RequestedBy: requestedBy,
			})
			if !tc.wantAccept {
				if err == nil {
					t.Fatalf("Cancel with %d byte reason succeeded: %+v", len(tc.reason), resp)
				}
				cancelAssertProblem(t, err, "urn:merge-train:invalid-request", 400, "invalid request", "reason must be at most 1024 bytes")
				got, found, err := env.svc.store.segmentByID(env.db, seg.ID)
				if err != nil || !found {
					t.Fatalf("loading segment after rejection: found=%v err=%v", found, err)
				}
				cancelAssertSegmentUnchanged(t, got, seg)
				if count := cancelTableCount(t, env.db, "events"); count != 0 {
					t.Errorf("events after rejection = %d, want 0", count)
				}
				if count := cancelTableCount(t, env.db, "actions"); count != 0 {
					t.Errorf("actions after rejection = %d, want 0", count)
				}
				if ids := tickOpenSegmentIDs(t, env, "main"); !reflect.DeepEqual(ids, []int64{seg.ID}) {
					t.Errorf("open segments after rejection = %v, want [%d]", ids, seg.ID)
				}
				return
			}
			if err != nil {
				t.Fatalf("Cancel with %d byte reason: %v", len(tc.reason), err)
			}
			if !reflect.DeepEqual(resp.VoidedSegments, []int64{seg.ID}) || resp.NextBase != target.TargetHead || resp.Cursor == 0 {
				t.Errorf("response = %+v, want voided [%d] next_base %s cursor > 0", resp, seg.ID, target.TargetHead)
			}
			got, found, err := env.svc.store.segmentByID(env.db, seg.ID)
			if err != nil || !found {
				t.Fatalf("loading voided segment: found=%v err=%v", found, err)
			}
			if got.State != "voided" || got.Why != tc.reason || got.Ended == nil || !got.Ended.Equal(env.now) {
				t.Errorf("voided segment state=%q why=%q ended=%v, want voided/%q/%v", got.State, got.Why, got.Ended, tc.reason, env.now)
			}
			events := tickEvents(t, env, "main")
			if len(events) != 1 {
				t.Fatalf("events = %d, want 1", len(events))
			}
			event := events[0]
			if event.Type != "segment_voided" || event.Reason != "cancelled" || event.ReasonDetail != tc.reason || event.By != requestedBy || event.NextBase != target.TargetHead {
				t.Errorf("event = %+v, want cancelled by %s detail %q next_base %s", event, requestedBy, tc.reason, target.TargetHead)
			}
			if event.ReasonDetail != tc.reason {
				t.Errorf("event reason_detail = %q, want %q", event.ReasonDetail, tc.reason)
			}
			payloads := tickPayloads(t, env, "main")
			if len(payloads) != 1 {
				t.Fatalf("stored payloads = %d, want 1", len(payloads))
			}
			detail, ok := payloads[0]["reason_detail"]
			if !ok || detail != tc.reason {
				t.Errorf("payload reason_detail = %v (present=%v), want %q", detail, ok, tc.reason)
			}
		})
	}
}

// TestCancelCascadeFirstMiddleLastAndFailed checks first, middle, last and failed segment cancellations roll back next_base and emit cascade events.
func TestCancelCascadeFirstMiddleLastAndFailed(t *testing.T) {
	type scenario struct {
		name         string
		specs        []cancelSegmentSpec
		cancelIndex  int
		nextBaseFunc func(targetHead string, segs []segmentRow) string
		subscribe    bool
	}
	scenarios := []scenario{
		{
			name:         "cancel first segment falls back to target head",
			specs:        []cancelSegmentSpec{{State: "accepted"}, {State: "checking"}, {State: "passed"}, {State: "failed"}},
			cancelIndex:  0,
			nextBaseFunc: func(targetHead string, _ []segmentRow) string { return targetHead },
			subscribe:    true,
		},
		{
			name:         "cancel middle segment rolls back to previous open head",
			specs:        []cancelSegmentSpec{{State: "accepted"}, {State: "checking"}, {State: "passed"}},
			cancelIndex:  1,
			nextBaseFunc: func(_ string, segs []segmentRow) string { return segs[0].Head },
			subscribe:    true,
		},
		{
			name:         "cancel last segment supersedes only itself",
			specs:        []cancelSegmentSpec{{State: "accepted"}, {State: "checking"}, {State: "passed"}},
			cancelIndex:  2,
			nextBaseFunc: func(_ string, segs []segmentRow) string { return segs[1].Head },
			subscribe:    false,
		},
		{
			name:         "cancel failed segment voids it and later segments",
			specs:        []cancelSegmentSpec{{State: "accepted"}, {State: "failed"}, {State: "checking"}, {State: "passed"}},
			cancelIndex:  1,
			nextBaseFunc: func(_ string, segs []segmentRow) string { return segs[0].Head },
			subscribe:    true,
		},
	}
	const (
		targetHead  = "target-head"
		reason      = "target moved; rebuilding against new next_base"
		requestedBy = "engineer/session-b"
	)
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			env := newActorTestEnv(t, nil)
			env.start(t)
			beforeTarget, segs := cancelSeedQueue(t, env, targetHead, sc.specs)
			targetSeg := segs[sc.cancelIndex]
			wantNextBase := sc.nextBaseFunc(targetHead, segs)
			wantVoided := make([]int64, 0, len(segs)-sc.cancelIndex)
			for _, segment := range segs[sc.cancelIndex:] {
				wantVoided = append(wantVoided, segment.ID)
			}
			wantOpen := make([]int64, 0, sc.cancelIndex)
			for _, segment := range segs[:sc.cancelIndex] {
				wantOpen = append(wantOpen, segment.ID)
			}

			var watcher *testWatcher
			var signal <-chan struct{}
			if sc.subscribe {
				var (
					actor *targetActor
					sub   watchSubscription
				)
				watcher, actor, sub = tickSubscribe(t, env, "main", 32)
				if sub.Cursor != 0 {
					t.Fatalf("subscription cursor = %d, want 0", sub.Cursor)
				}
				signal = actor.eventSignal()
			}

			resp, err := env.svc.Cancel(context.Background(), CancelRequest{
				ID:          targetSeg.ID,
				Reason:      reason,
				RequestedBy: requestedBy,
			})
			if err != nil {
				t.Fatalf("Cancel: %v", err)
			}
			if !reflect.DeepEqual(resp.VoidedSegments, wantVoided) {
				t.Errorf("voided_segments = %v, want %v", resp.VoidedSegments, wantVoided)
			}
			if resp.NextBase != wantNextBase {
				t.Errorf("response next_base = %q, want %q", resp.NextBase, wantNextBase)
			}

			events := tickEvents(t, env, "main")
			if len(events) != len(wantVoided) {
				t.Fatalf("events = %d, want %d", len(events), len(wantVoided))
			}
			if resp.Cursor != events[len(events)-1].ID {
				t.Errorf("response cursor = %d, want last event id %d", resp.Cursor, events[len(events)-1].ID)
			}
			payloads := tickPayloads(t, env, "main")
			if len(payloads) != len(wantVoided) {
				t.Fatalf("stored payloads = %d, want %d", len(payloads), len(wantVoided))
			}
			for i, segment := range segs[sc.cancelIndex:] {
				wantReason := "superseded"
				if i == 0 {
					wantReason = "cancelled"
				}
				event := events[i]
				if event.Type != "segment_voided" || event.Target != "main" || event.SchemaVersion != 1 {
					t.Errorf("event %d header = %+v", i, event)
				}
				if event.SegmentID != segment.ID || event.Branch != segment.Branch || event.Head != segment.Head {
					t.Errorf("event %d locator = %+v, want segment %+v", i, event, segment)
				}
				if event.Reason != wantReason || event.ReasonDetail != reason || event.By != requestedBy || event.NextBase != wantNextBase {
					t.Errorf("event %d reason/detail/by/next_base = %q/%q/%q/%q, want %q/%q/%q/%q",
						i, event.Reason, event.ReasonDetail, event.By, event.NextBase,
						wantReason, reason, requestedBy, wantNextBase)
				}
				if !event.At.Equal(env.now) {
					t.Errorf("event %d at = %v, want %v", i, event.At, env.now)
				}
				if i > 0 && event.ID <= events[i-1].ID {
					t.Errorf("event ids not ascending: %d then %d", events[i-1].ID, event.ID)
				}

				payload := payloads[i]
				for _, key := range []string{"target", "schema_version", "segment_id", "branch", "head", "reason", "reason_detail", "by", "next_base"} {
					if _, ok := payload[key]; !ok {
						t.Errorf("payload %d missing key %q: %v", i, key, payload)
					}
				}
				if payload["target"] != "main" || payload["schema_version"] != float64(1) {
					t.Errorf("payload %d header = %v", i, payload)
				}
				if tickPayloadInt64(t, payload, "segment_id") != segment.ID {
					t.Errorf("payload %d segment_id = %v, want %d", i, payload["segment_id"], segment.ID)
				}
				if payload["branch"] != segment.Branch || payload["head"] != segment.Head {
					t.Errorf("payload %d branch/head = %v/%v, want %q/%q", i, payload["branch"], payload["head"], segment.Branch, segment.Head)
				}
				if payload["reason"] != wantReason || payload["reason_detail"] != reason || payload["by"] != requestedBy || payload["next_base"] != wantNextBase {
					t.Errorf("payload %d fields = %v", i, payload)
				}

				got, found, err := env.svc.store.segmentByID(env.db, segment.ID)
				if err != nil || !found {
					t.Fatalf("loading voided segment %d: found=%v err=%v", segment.ID, found, err)
				}
				if got.State != "voided" || got.Why != reason {
					t.Errorf("voided segment %d state/why = %q/%q, want voided/%q", segment.ID, got.State, got.Why, reason)
				}
				if got.Ended == nil || !got.Ended.Equal(env.now) || got.Ended.Location() != time.UTC {
					t.Errorf("voided segment %d ended = %v, want %v UTC", segment.ID, got.Ended, env.now)
				}
				if got.Branch != segment.Branch || got.Head != segment.Head || got.Base != segment.Base || got.Kind != segment.Kind || got.RequestedBy != segment.RequestedBy || !got.AcceptedAt.Equal(segment.AcceptedAt) {
					t.Errorf("voided segment %d lost immutable fields: got %+v want %+v", segment.ID, got, segment)
				}
			}

			for _, segment := range segs[:sc.cancelIndex] {
				got, found, err := env.svc.store.segmentByID(env.db, segment.ID)
				if err != nil || !found {
					t.Fatalf("loading surviving segment %d: found=%v err=%v", segment.ID, found, err)
				}
				cancelAssertSegmentUnchanged(t, got, segment)
			}
			if ids := tickOpenSegmentIDs(t, env, "main"); !reflect.DeepEqual(ids, wantOpen) {
				t.Errorf("open segments = %v, want %v", ids, wantOpen)
			}

			gotTarget, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
			if err != nil || !found {
				t.Fatalf("loading target after cancel: found=%v err=%v", found, err)
			}
			if gotTarget.NextBase != wantNextBase || gotTarget.LastCursor != resp.Cursor {
				t.Errorf("target next_base/cursor = %q/%d, want %q/%d", gotTarget.NextBase, gotTarget.LastCursor, wantNextBase, resp.Cursor)
			}
			if gotTarget.TargetHead != beforeTarget.TargetHead || gotTarget.LastLandedHead != beforeTarget.LastLandedHead {
				t.Errorf("target heads = %q/%q, want %q/%q", gotTarget.TargetHead, gotTarget.LastLandedHead, beforeTarget.TargetHead, beforeTarget.LastLandedHead)
			}
			if !cancelTimePtrEqual(gotTarget.ObservedAt, beforeTarget.ObservedAt) {
				t.Errorf("target observed_at = %v, want unchanged %v", gotTarget.ObservedAt, beforeTarget.ObservedAt)
			}
			if gotTarget.InvalidAt != nil {
				t.Errorf("target invalid_at = %v, want nil", gotTarget.InvalidAt)
			}

			if count := cancelTableCount(t, env.db, "actions"); count != 0 {
				t.Errorf("actions = %d for segments without checks, want 0", count)
			}
			if calls := env.gh.cancelledRunCalls(); len(calls) != 0 {
				t.Errorf("CancelRun calls = %v, want none", calls)
			}
			if calls := env.gh.closedCheckRequests(); len(calls) != 0 {
				t.Errorf("CloseCheckRequest calls = %v, want none", calls)
			}
			if calls := env.gh.deletedBranchCalls(); len(calls) != 0 {
				t.Errorf("DeleteBranch calls = %v, want none", calls)
			}
			if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
				t.Errorf("BranchHead calls = %d, want 0", calls)
			}

			if sc.subscribe {
				if watcher.isClosed() {
					t.Error("watcher was closed by cancel")
				}
				received := watcher.snapshot()
				if !reflect.DeepEqual(cancelWatchEventIDs(received), cancelWatchEventIDs(events)) {
					t.Errorf("watcher event ids = %v, want %v", cancelWatchEventIDs(received), cancelWatchEventIDs(events))
				}
				for i := range received {
					if received[i].Type != events[i].Type || received[i].SegmentID != events[i].SegmentID || received[i].Reason != events[i].Reason || received[i].NextBase != events[i].NextBase {
						t.Errorf("watcher event %d = %+v, want %+v", i, received[i], events[i])
					}
				}
				select {
				case <-signal:
				default:
					t.Error("event waiter was not woken by cancel commit")
				}
			}
		})
	}
}

// TestCancelQueuesPendingActionsWithoutBranchDeletion checks pending close and cancel intents are written without GitHub calls or branch deletion.
func TestCancelQueuesPendingActionsWithoutBranchDeletion(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.start(t)
	env.svc.pendingActionHook = &recordingVoidHooks{}
	const (
		targetHead  = "target-head"
		reason      = "withdrawing the queued work"
		requestedBy = "engineer/session-a"
	)
	_, segs := cancelSeedQueue(t, env, targetHead, []cancelSegmentSpec{
		{State: "accepted"},
		{State: "checking", CheckPR: cancelIntPtr(101)},
		{State: "passed", CheckPR: cancelIntPtr(202)},
		{State: "failed"},
		{State: "accepted"},
	})
	cancelSeedRun(t, env, segs[1].ID, 9000, true)
	cancelSeedRun(t, env, segs[1].ID, 9001, false)
	cancelSeedRun(t, env, segs[1].ID, 9002, false)
	cancelSeedRun(t, env, segs[2].ID, 9003, true)
	cancelSeedRun(t, env, segs[3].ID, 9004, false)

	resp, err := env.svc.Cancel(context.Background(), CancelRequest{
		ID:          segs[0].ID,
		Reason:      reason,
		RequestedBy: requestedBy,
	})
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	wantVoided := []int64{segs[0].ID, segs[1].ID, segs[2].ID, segs[3].ID, segs[4].ID}
	if !reflect.DeepEqual(resp.VoidedSegments, wantVoided) {
		t.Errorf("voided_segments = %v, want %v", resp.VoidedSegments, wantVoided)
	}
	if resp.NextBase != targetHead {
		t.Errorf("next_base = %q, want %q", resp.NextBase, targetHead)
	}

	type expectedAction struct {
		kind   string
		intent string
	}
	wantActions := []expectedAction{
		{"close_check_request", fmt.Sprintf(`{"number":101,"branch":%q,"head":%q}`, segs[1].Branch, segs[1].Head)},
		{"cancel_run", fmt.Sprintf(`{"run_id":9001,"segment_id":%d}`, segs[1].ID)},
		{"cancel_run", fmt.Sprintf(`{"run_id":9002,"segment_id":%d}`, segs[1].ID)},
		{"close_check_request", fmt.Sprintf(`{"number":202,"branch":%q,"head":%q}`, segs[2].Branch, segs[2].Head)},
		{"cancel_run", fmt.Sprintf(`{"run_id":9004,"segment_id":%d}`, segs[3].ID)},
	}
	actions := tickActions(t, env, "main")
	if len(actions) != len(wantActions) {
		t.Fatalf("actions = %d (%+v), want %d", len(actions), actions, len(wantActions))
	}
	for i, action := range actions {
		want := wantActions[i]
		if action.Kind != want.kind || action.Intent != want.intent {
			t.Errorf("action %d = kind %q intent %q, want kind %q intent %q", i, action.Kind, action.Intent, want.kind, want.intent)
		}
		if action.Repo != env.repo || action.Target != "main" {
			t.Errorf("action %d target = %s/%s, want %s/main", i, action.Repo, action.Target, env.repo)
		}
		if action.Status != "pending" || action.Result != "" || action.Finished != nil {
			t.Errorf("action %d status/result/finished = %q/%q/%v, want pending/\"\"/nil", i, action.Status, action.Result, action.Finished)
		}
		if !action.Created.Equal(env.now) || action.Created.Location() != time.UTC {
			t.Errorf("action %d created = %v, want %v UTC", i, action.Created, env.now)
		}
		intent := tickDecodeIntent(t, action.Intent)
		switch action.Kind {
		case "close_check_request":
			if intent["branch"] == nil || intent["head"] == nil || intent["number"] == nil {
				t.Errorf("close intent %d = %v, want number, branch and head", i, intent)
			}
			if _, ok := intent["check_pr"]; ok {
				t.Errorf("close intent %d = %v, want no check_pr field", i, intent)
			}
		case "cancel_run":
			if intent["run_id"] == nil || intent["segment_id"] == nil {
				t.Errorf("cancel intent %d = %v, want run_id and segment_id", i, intent)
			}
		default:
			t.Errorf("action %d has unexpected kind %q", i, action.Kind)
		}
		if action.Kind == "delete_branch" {
			t.Errorf("action %d is delete_branch, want no branch deletion on cancel", i)
		}
	}
	var deleteActions int64
	if err := env.db.Table("actions").Where("kind = ?", "delete_branch").Count(&deleteActions).Error; err != nil {
		t.Fatalf("counting delete_branch actions: %v", err)
	}
	if deleteActions != 0 {
		t.Errorf("delete_branch actions = %d, want 0", deleteActions)
	}

	events := tickEvents(t, env, "main")
	if len(events) != len(wantVoided) {
		t.Fatalf("events = %d, want %d", len(events), len(wantVoided))
	}
	for i, event := range events {
		wantReason := "superseded"
		if i == 0 {
			wantReason = "cancelled"
		}
		if event.Type != "segment_voided" || event.SegmentID != segs[i].ID || event.Reason != wantReason || event.ReasonDetail != reason || event.By != requestedBy || event.NextBase != targetHead {
			t.Errorf("event %d = %+v, want %s segment %d by %s next_base %s", i, event, wantReason, segs[i].ID, requestedBy, targetHead)
		}
		if event.Target != "main" || event.Branch != segs[i].Branch || event.Head != segs[i].Head {
			t.Errorf("event %d locator = %+v, want segment %d fields", i, event, segs[i].ID)
		}
	}
	if resp.Cursor != events[len(events)-1].ID {
		t.Errorf("response cursor = %d, want %d", resp.Cursor, events[len(events)-1].ID)
	}

	if calls := env.gh.cancelledRunCalls(); len(calls) != 0 {
		t.Errorf("CancelRun calls = %v, want none", calls)
	}
	if calls := env.gh.closedCheckRequests(); len(calls) != 0 {
		t.Errorf("CloseCheckRequest calls = %v, want none", calls)
	}
	if calls := env.gh.deletedBranchCalls(); len(calls) != 0 {
		t.Errorf("DeleteBranch calls = %v, want none", calls)
	}
	if ids := tickOpenSegmentIDs(t, env, "main"); len(ids) != 0 {
		t.Errorf("open segments after full cancel = %v, want none", ids)
	}
}

// TestCancelPostCommitHooks checks that void hooks run after commit with the committed state and event order.
func TestCancelPostCommitHooks(t *testing.T) {
	t.Run("hooks run after commit and observe committed state", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		_, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{
			{State: "accepted"},
			{State: "checking", CheckPR: cancelIntPtr(101)},
		})
		cancelSeedRun(t, env, segs[1].ID, 9301, false)
		watcher, _, _ := tickSubscribe(t, env, "main", 10)

		var obs []string
		var errs []error
		var hookActions []actionRow
		hooks := &recordingVoidHooks{}
		hooks.onCall = func(kind, target string, segmentIDs, actionIDs []int64) {
			obs = append(obs, kind)
			if target != "main" {
				errs = append(errs, fmt.Errorf("hook target = %q, want main", target))
			}
			if received := watcher.snapshot(); len(received) != 2 || received[0].Type != "segment_voided" || received[1].Type != "segment_voided" {
				errs = append(errs, fmt.Errorf("watcher events at %s hook = %+v, want two segment_voided", kind, received))
			}
			targetRow, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
			if err != nil || !found || targetRow.NextBase != "target-head" {
				errs = append(errs, fmt.Errorf("target at %s hook = %+v found=%v err=%v", kind, targetRow, found, err))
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
			} else if kind == "segments" {
				hookActions = actions
				if len(segmentIDs) != 2 || segmentIDs[0] != segs[0].ID || segmentIDs[1] != segs[1].ID {
					errs = append(errs, fmt.Errorf("segment hook IDs = %v, want [%d %d]", segmentIDs, segs[0].ID, segs[1].ID))
				}
			} else if len(actionIDs) != 2 || actionIDs[0] != actions[0].ID || actionIDs[1] != actions[1].ID {
				errs = append(errs, fmt.Errorf("action hook IDs = %v, want [%d %d]", actionIDs, actions[0].ID, actions[1].ID))
			}
		}
		env.svc.voidSegmentHook = hooks
		env.svc.pendingActionHook = hooks

		resp, err := env.svc.Cancel(context.Background(), CancelRequest{
			ID:          segs[0].ID,
			Reason:      "withdraw",
			RequestedBy: "engineer/session-a",
		})
		if err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if len(errs) != 0 {
			t.Errorf("hook observations: %v", errs)
		}
		if len(obs) != 2 || obs[0] != "segments" || obs[1] != "actions" {
			t.Errorf("hook order = %v, want [segments actions]", obs)
		}
		if !reflect.DeepEqual(resp.VoidedSegments, []int64{segs[0].ID, segs[1].ID}) {
			t.Errorf("voided_segments = %v", resp.VoidedSegments)
		}
		if len(hookActions) != 2 || hookActions[0].Kind != "close_check_request" || hookActions[1].Kind != "cancel_run" {
			t.Errorf("hook observed actions = %+v", hookActions)
		}
		calls := hooks.snapshotCalls()
		if len(calls) != 2 || len(calls[0].SegmentIDs) != 2 || len(calls[1].ActionIDs) != 2 {
			t.Errorf("recorded hook calls = %+v", calls)
		}
	})

	t.Run("hook error does not roll back commit", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		logs := &syncBuffer{}
		env.svc.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		env.start(t)
		_, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{
			{State: "checking", CheckPR: cancelIntPtr(101)},
		})
		cancelSeedRun(t, env, segs[0].ID, 9302, false)
		segmentErr := errors.New("segment hook failed")
		actionErr := errors.New("action hook failed")
		hooks := &recordingVoidHooks{segmentErr: segmentErr, actionErr: actionErr}
		env.svc.voidSegmentHook = hooks
		env.svc.pendingActionHook = hooks

		resp, err := env.svc.Cancel(context.Background(), CancelRequest{
			ID:          segs[0].ID,
			Reason:      "withdraw",
			RequestedBy: "engineer/session-a",
		})
		if err != nil {
			t.Fatalf("Cancel returned error after hook failure: %v", err)
		}
		if !reflect.DeepEqual(resp.VoidedSegments, []int64{segs[0].ID}) {
			t.Errorf("voided_segments = %v, want [%d]", resp.VoidedSegments, segs[0].ID)
		}
		seg, found, err := env.svc.store.segmentByID(env.db, segs[0].ID)
		if err != nil || !found || seg.State != "voided" || seg.Ended == nil {
			t.Errorf("committed segment = %+v found=%v err=%v", seg, found, err)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 1 || events[0].Type != "segment_voided" || events[0].ID != resp.Cursor {
			t.Errorf("committed events = %+v, want segment_voided at cursor %d", events, resp.Cursor)
		}
		actions := tickActions(t, env, "main")
		if len(actions) != 2 || actions[0].Kind != "close_check_request" || actions[1].Kind != "cancel_run" {
			t.Errorf("committed actions = %+v, want two pending actions", actions)
		}
		targetRow, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil || !found || targetRow.NextBase != "target-head" {
			t.Errorf("committed target = %+v found=%v err=%v", targetRow, found, err)
		}
		calls := hooks.snapshotCalls()
		if len(calls) != 2 || calls[0].Kind != "segments" || calls[1].Kind != "actions" {
			t.Errorf("hook calls after first error = %+v, want both segments and actions", calls)
		}
		if !strings.Contains(logs.String(), "train post-commit hook failed") {
			t.Errorf("hook failures were not logged: %q", logs.String())
		}
	})

	t.Run("failed cancellation does not invoke hooks", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{{State: "accepted"}})
		hooks := &recordingVoidHooks{}
		env.svc.voidSegmentHook = hooks
		env.svc.pendingActionHook = hooks
		_, err := env.svc.Cancel(context.Background(), CancelRequest{
			ID:          9999,
			RequestedBy: "engineer/session-a",
		})
		cancelAssertProblem(t, err, problem.ProblemTypePrefix+"not-found", 404, "segment not found", "")
		if calls := hooks.snapshotCalls(); len(calls) != 0 {
			t.Errorf("hooks invoked on failed cancel: %+v", calls)
		}
	})
}

// TestCancelHooksRunWithInternalContextWhenCanceledDuringCommit checks Cancel waits for a started transaction to finish, returns its true result, and runs hooks once with an uncancelable context.
func TestCancelHooksRunWithInternalContextWhenCanceledDuringCommit(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.start(t)
	checkPR := 113
	_, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{{
		State:   "checking",
		CheckPR: cancelIntPtr(checkPR),
	}})
	cancelSeedRun(t, env, segs[0].ID, 913, false)
	segID := segs[0].ID

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() {
		releaseOnce.Do(func() { close(release) })
	}
	defer unblock()
	var updateOnce sync.Once
	if err := env.db.Callback().Update().Before("gorm:update").Register("test:cancel_during_cancel_commit", func(tx *gorm.DB) {
		updateOnce.Do(func() {
			cancel()
			close(started)
			<-release
		})
	}); err != nil {
		t.Fatalf("registering cancel callback: %v", err)
	}

	type hookObservation struct {
		kind         string
		ctxErr       error
		segmentState string
		nextBase     string
		eventTypes   []string
		actionCount  int64
		err          error
	}
	observations := make(chan hookObservation, 4)
	hooks := &recordingVoidHooks{}
	hooks.onCtxCall = func(hctx context.Context, kind, target string, segmentIDs, actionIDs []int64) {
		obs := hookObservation{kind: kind, ctxErr: hctx.Err()}
		seg, found, err := env.svc.store.segmentByID(env.db, segID)
		if err != nil || !found {
			obs.err = fmt.Errorf("loading committed segment: found=%v err=%v", found, err)
		} else {
			obs.segmentState = seg.State
		}
		row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil || !found {
			obs.err = errors.Join(obs.err, fmt.Errorf("loading committed target: found=%v err=%v", found, err))
		} else {
			obs.nextBase = row.NextBase
		}
		events, err := env.svc.store.eventsAfter(env.db, env.repo, "main", 0, 0, 0)
		if err != nil {
			obs.err = errors.Join(obs.err, err)
		} else {
			for _, event := range events {
				obs.eventTypes = append(obs.eventTypes, event.Type)
			}
		}
		if err := env.db.Table("actions").Where("repo = ? AND target = ?", env.repo, "main").Count(&obs.actionCount).Error; err != nil {
			obs.err = errors.Join(obs.err, err)
		}
		observations <- obs
	}
	env.svc.voidSegmentHook = hooks
	env.svc.pendingActionHook = hooks

	var resp CancelResponse
	cancelDone := make(chan error, 1)
	go func() {
		var err error
		resp, err = env.svc.Cancel(ctx, CancelRequest{
			ID:          segID,
			Reason:      "withdraw",
			RequestedBy: "engineer/session-a",
		})
		cancelDone <- err
	}()
	select {
	case <-started:
	case <-time.After(testHangTimeout):
		t.Fatal("cancel transaction did not reach update callback")
	}
	select {
	case err := <-cancelDone:
		unblock()
		t.Fatalf("Cancel returned before the transaction finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	var err error
	select {
	case err = <-cancelDone:
	case <-time.After(testHangTimeout):
		t.Fatal("Cancel did not return after the transaction finished")
	}
	if err != nil {
		t.Fatalf("Cancel with a canceled request context: %v", err)
	}
	if len(resp.VoidedSegments) != 1 || resp.VoidedSegments[0] != segID {
		t.Errorf("Cancel voided_segments = %v, want [%d]", resp.VoidedSegments, segID)
	}
	if resp.NextBase != "target-head" {
		t.Errorf("Cancel next_base = %q, want target-head", resp.NextBase)
	}

	var got []hookObservation
	for len(got) < 2 {
		select {
		case obs := <-observations:
			got = append(got, obs)
		case <-time.After(testHangTimeout):
			t.Fatalf("hooks did not run twice after committed cancel, got %d observations", len(got))
		}
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after committed cancel: %v", err)
	}
	events, err := env.svc.store.eventsAfter(env.db, env.repo, "main", 0, 0, 0)
	if err != nil || len(events) != 1 || resp.Cursor != events[0].ID {
		t.Errorf("Cancel cursor = %d, events = %+v, err = %v, want the single segment_voided event cursor", resp.Cursor, events, err)
	}
	if calls := hooks.snapshotCalls(); len(calls) != 2 || calls[0].Kind != "segments" || calls[1].Kind != "actions" {
		t.Errorf("hook calls = %+v, want exactly segments then actions", calls)
	}
	for i, obs := range got {
		if obs.ctxErr != nil {
			t.Errorf("hook %d (%s) context error = %v, want nil", i, obs.kind, obs.ctxErr)
		}
		if obs.err != nil {
			t.Errorf("hook %d (%s) observation error: %v", i, obs.kind, obs.err)
		}
		if obs.segmentState != "voided" {
			t.Errorf("hook %d (%s) observed segment state = %q, want voided", i, obs.kind, obs.segmentState)
		}
		if obs.nextBase != "target-head" {
			t.Errorf("hook %d (%s) observed next_base = %q, want target-head", i, obs.kind, obs.nextBase)
		}
		if len(obs.eventTypes) != 1 || obs.eventTypes[0] != "segment_voided" {
			t.Errorf("hook %d (%s) observed events = %v, want [segment_voided]", i, obs.kind, obs.eventTypes)
		}
		if obs.actionCount != 2 {
			t.Errorf("hook %d (%s) observed %d actions, want 2", i, obs.kind, obs.actionCount)
		}
	}
	if len(got) != 2 || got[0].kind != "segments" || got[1].kind != "actions" {
		t.Errorf("hook order = %+v, want segments then actions", got)
	}
}

// TestCancelInvalidStatesAndTargetInvalid checks landed, voided and invalid-target segments are refused without mutation.
func TestCancelInvalidStatesAndTargetInvalid(t *testing.T) {
	t.Run("landed segment is rejected without mutation", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		target := tickSeedTarget(t, env, "main", "target-head", env.now)
		endedAt := env.now.Add(-time.Hour)
		row := segmentRow{
			Repo:        env.repo,
			Target:      "main",
			Branch:      "train/main/landed",
			Kind:        "segment",
			Base:        "target-head",
			Head:        "landed-head",
			Tag:         "tag-landed",
			RequestedBy: "session-a",
			State:       "landed",
			CheckPR:     cancelIntPtr(301),
			AcceptedAt:  env.now.Add(-2 * time.Hour),
			Ended:       &endedAt,
		}
		seg := cancelInsertSegment(t, env, row)
		watcher, actor, _ := tickSubscribe(t, env, "main", 10)
		signal := actor.eventSignal()

		resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, RequestedBy: "engineer/session-b"})
		if err == nil {
			t.Fatalf("Cancel on landed segment succeeded with %+v", resp)
		}
		cancelAssertProblem(t, err, "urn:merge-train:invalid-state", 409, "segment already landed", "a landed segment cannot be cancelled")

		got, found, err := env.svc.store.segmentByID(env.db, seg.ID)
		if err != nil || !found {
			t.Fatalf("loading landed segment: found=%v err=%v", found, err)
		}
		cancelAssertSegmentUnchanged(t, got, seg)
		gotTarget, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		cancelAssertTargetUnchanged(t, gotTarget, target)
		if count := cancelTableCount(t, env.db, "events"); count != 0 {
			t.Errorf("events = %d, want 0", count)
		}
		if count := cancelTableCount(t, env.db, "actions"); count != 0 {
			t.Errorf("actions = %d, want 0", count)
		}
		if received := watcher.snapshot(); len(received) != 0 {
			t.Errorf("watcher received %d events, want 0", len(received))
		}
		select {
		case <-signal:
			t.Error("event waiter woken by rejected cancel")
		default:
		}
	})

	t.Run("voided segment is rejected without mutation", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		target := tickSeedTarget(t, env, "main", "target-head", env.now)
		endedAt := env.now.Add(-time.Hour)
		row := segmentRow{
			Repo:        env.repo,
			Target:      "main",
			Branch:      "train/main/voided",
			Kind:        "segment",
			Base:        "target-head",
			Head:        "voided-head",
			RequestedBy: "session-a",
			State:       "voided",
			AcceptedAt:  env.now.Add(-2 * time.Hour),
			Ended:       &endedAt,
			Why:         "cancelled earlier",
		}
		seg := cancelInsertSegment(t, env, row)
		resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, RequestedBy: "engineer/session-b", Reason: "again"})
		if err == nil {
			t.Fatalf("Cancel on voided segment succeeded with %+v", resp)
		}
		cancelAssertProblem(t, err, "urn:merge-train:invalid-state", 409, "segment already voided", "a voided segment cannot be cancelled")

		got, found, err := env.svc.store.segmentByID(env.db, seg.ID)
		if err != nil || !found {
			t.Fatalf("loading voided segment: found=%v err=%v", found, err)
		}
		cancelAssertSegmentUnchanged(t, got, seg)
		gotTarget, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		cancelAssertTargetUnchanged(t, gotTarget, target)
		if count := cancelTableCount(t, env.db, "events"); count != 0 {
			t.Errorf("events = %d, want 0", count)
		}
		if count := cancelTableCount(t, env.db, "actions"); count != 0 {
			t.Errorf("actions = %d, want 0", count)
		}
	})

	t.Run("invalid target rejects open segment", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		target, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{{State: "accepted"}})
		seg := segs[0]
		invalidAt := env.now
		target.InvalidAt = &invalidAt
		if err := env.svc.store.updateTarget(env.db, target); err != nil {
			t.Fatalf("marking target invalid: %v", err)
		}
		beforeTarget, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")

		resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, RequestedBy: "engineer/session-b", Reason: "withdraw"})
		if err == nil {
			t.Fatalf("Cancel on invalid target succeeded with %+v", resp)
		}
		cancelAssertProblem(t, err, "urn:merge-train:invalid-state", 409, "target is invalid", "the target is invalid; the segment cannot be cancelled")

		got, found, err := env.svc.store.segmentByID(env.db, seg.ID)
		if err != nil || !found {
			t.Fatalf("loading segment on invalid target: found=%v err=%v", found, err)
		}
		cancelAssertSegmentUnchanged(t, got, seg)
		gotTarget, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		cancelAssertTargetUnchanged(t, gotTarget, beforeTarget)
		if count := cancelTableCount(t, env.db, "events"); count != 0 {
			t.Errorf("events = %d, want 0", count)
		}
		if count := cancelTableCount(t, env.db, "actions"); count != 0 {
			t.Errorf("actions = %d, want 0", count)
		}
	})

	t.Run("target invalidated by tick rejects already voided segments", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("main", "head-0")
		})
		env.start(t)
		_, segs := cancelSeedQueue(t, env, "head-0", []cancelSegmentSpec{{State: "accepted"}, {State: "checking"}})
		env.gh.removeBranch("main")
		if err := env.svc.TickNow(context.Background(), "main"); err != nil {
			t.Fatalf("TickNow on missing target: %v", err)
		}
		beforeEvents := tickEvents(t, env, "main")
		if len(beforeEvents) != 3 {
			t.Fatalf("events after target missing = %d, want 3", len(beforeEvents))
		}
		beforeTarget, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		if beforeTarget.InvalidAt == nil {
			t.Fatal("target was not marked invalid by missing tick")
		}
		beforeSeg, found, err := env.svc.store.segmentByID(env.db, segs[0].ID)
		if err != nil || !found {
			t.Fatalf("loading voided segment: found=%v err=%v", found, err)
		}
		if beforeSeg.State != "voided" {
			t.Fatalf("segment state after target missing = %q, want voided", beforeSeg.State)
		}

		resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: segs[0].ID, RequestedBy: "engineer/session-b", Reason: "withdraw"})
		if err == nil {
			t.Fatalf("Cancel after target missing succeeded with %+v", resp)
		}
		cancelAssertProblem(t, err, "urn:merge-train:invalid-state", 409, "segment already voided", "a voided segment cannot be cancelled")

		gotSeg, _, _ := env.svc.store.segmentByID(env.db, segs[0].ID)
		cancelAssertSegmentUnchanged(t, gotSeg, beforeSeg)
		gotTarget, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
		cancelAssertTargetUnchanged(t, gotTarget, beforeTarget)
		if events := tickEvents(t, env, "main"); len(events) != len(beforeEvents) {
			t.Errorf("events after rejected cancel = %d, want %d", len(events), len(beforeEvents))
		}
		if count := cancelTableCount(t, env.db, "actions"); count != 0 {
			t.Errorf("actions after rejected cancel = %d, want 0", count)
		}
	})
}

// TestCancelRollbackOnCommitFailure checks a failed event insert rolls back segment, target, action and watcher effects.
func TestCancelRollbackOnCommitFailure(t *testing.T) {
	env := newActorTestEnv(t, nil)
	logs := &syncBuffer{}
	env.svc.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	env.start(t)
	target, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{
		{State: "checking", CheckPR: cancelIntPtr(101)},
	})
	seg := segs[0]
	cancelSeedRun(t, env, seg.ID, 9100, false)
	watcher, actor, _ := tickSubscribe(t, env, "main", 10)
	signal := actor.eventSignal()

	if err := env.db.Exec("CREATE TRIGGER cancel_test_fail_events BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT, 'event insert failed'); END;").Error; err != nil {
		t.Fatalf("creating failing event trigger: %v", err)
	}

	resp, err := env.svc.Cancel(context.Background(), CancelRequest{
		ID:          seg.ID,
		Reason:      "withdraw during rollback test",
		RequestedBy: "engineer/session-b",
	})
	if err == nil {
		t.Fatalf("Cancel with failing event insert succeeded: %+v", resp)
	}
	cancelAssertProblem(t, err, "", 500, "Internal Server Error", "internal server error")
	perr := cancelProblem(t, err)
	if len(perr.Ext) != 0 || strings.Contains(perr.Detail, "event insert failed") || strings.Contains(perr.Type, "internal-error") {
		t.Errorf("base 500 problem leaked internal detail or code: %+v", perr)
	}
	if logText := logs.String(); !strings.Contains(logText, "train storage error") || !strings.Contains(logText, "event insert failed") {
		t.Errorf("underlying store failure was not logged: %q", logText)
	}

	got, found, err := env.svc.store.segmentByID(env.db, seg.ID)
	if err != nil || !found {
		t.Fatalf("loading segment after rollback: found=%v err=%v", found, err)
	}
	cancelAssertSegmentUnchanged(t, got, seg)
	gotTarget, _, _ := env.svc.store.targetByKey(env.db, env.repo, "main")
	cancelAssertTargetUnchanged(t, gotTarget, target)
	if count := cancelTableCount(t, env.db, "events"); count != 0 {
		t.Errorf("events after rollback = %d, want 0", count)
	}
	if count := cancelTableCount(t, env.db, "actions"); count != 0 {
		t.Errorf("actions after rollback = %d, want 0", count)
	}
	if ids := tickOpenSegmentIDs(t, env, "main"); !reflect.DeepEqual(ids, []int64{seg.ID}) {
		t.Errorf("open segments after rollback = %v, want [%d]", ids, seg.ID)
	}
	if received := watcher.snapshot(); len(received) != 0 {
		t.Errorf("watcher received %d events after rollback, want 0", len(received))
	}
	select {
	case <-signal:
		t.Error("event waiter woken by failed commit")
	default:
	}
}

// TestCancelConcurrentRequests checks concurrent cancellations of one segment allow exactly one cascade.
func TestCancelConcurrentRequests(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.start(t)
	target, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{
		{State: "accepted"},
		{State: "checking"},
		{State: "passed"},
	})
	const workers = 2
	req := CancelRequest{
		ID:          segs[1].ID,
		Reason:      "concurrent withdraw",
		RequestedBy: "engineer/session-a",
	}
	begin := make(chan struct{})
	var wg sync.WaitGroup
	responses := make([]CancelResponse, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-begin
			responses[i], errs[i] = env.svc.Cancel(context.Background(), req)
		}(i)
	}
	close(begin)
	wg.Wait()

	successes := 0
	conflicts := 0
	var successResp CancelResponse
	for i := 0; i < workers; i++ {
		if errs[i] == nil {
			successes++
			successResp = responses[i]
			continue
		}
		conflicts++
		cancelAssertProblem(t, errs[i], "urn:merge-train:invalid-state", 409, "segment already voided", "a voided segment cannot be cancelled")
	}
	if successes != 1 || conflicts != workers-1 {
		t.Fatalf("successes=%d conflicts=%d, want 1 and %d", successes, conflicts, workers-1)
	}
	wantVoided := []int64{segs[1].ID, segs[2].ID}
	if !reflect.DeepEqual(successResp.VoidedSegments, wantVoided) {
		t.Errorf("voided_segments = %v, want %v", successResp.VoidedSegments, wantVoided)
	}
	if successResp.NextBase != segs[0].Head {
		t.Errorf("next_base = %q, want %q", successResp.NextBase, segs[0].Head)
	}

	events := tickEvents(t, env, "main")
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	if successResp.Cursor != events[len(events)-1].ID {
		t.Errorf("response cursor = %d, want %d", successResp.Cursor, events[len(events)-1].ID)
	}
	if ids := tickOpenSegmentIDs(t, env, "main"); !reflect.DeepEqual(ids, []int64{segs[0].ID}) {
		t.Errorf("open segments = %v, want [%d]", ids, segs[0].ID)
	}
	gotTarget, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	if gotTarget.NextBase != segs[0].Head || gotTarget.LastCursor != successResp.Cursor {
		t.Errorf("target next_base/cursor = %q/%d, want %q/%d", gotTarget.NextBase, gotTarget.LastCursor, segs[0].Head, successResp.Cursor)
	}
	if gotTarget.TargetHead != target.TargetHead {
		t.Errorf("target head = %q, want unchanged %q", gotTarget.TargetHead, target.TargetHead)
	}
	for i, id := range wantVoided {
		got, found, err := env.svc.store.segmentByID(env.db, id)
		if err != nil || !found {
			t.Fatalf("loading voided segment %d: found=%v err=%v", id, found, err)
		}
		if got.State != "voided" || got.Why != req.Reason || got.Ended == nil || !got.Ended.Equal(env.now) {
			t.Errorf("segment %d = state %q why %q ended %v", id, got.State, got.Why, got.Ended)
		}
		wantReason := "superseded"
		if i == 0 {
			wantReason = "cancelled"
		}
		if events[i].SegmentID != id || events[i].Reason != wantReason || events[i].NextBase != segs[0].Head {
			t.Errorf("event %d = %+v, want segment %d reason %s next_base %s", i, events[i], id, wantReason, segs[0].Head)
		}
	}
}

// TestCancelNextBaseFallsBackToLastLandedHead checks that cancelling the first segment rolls back to the last landed head, or target head when empty.
func TestCancelNextBaseFallsBackToLastLandedHead(t *testing.T) {
	t.Run("prefers last landed head over stale target head", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		target, segs := cancelSeedQueue(t, env, "stale-target-head", []cancelSegmentSpec{{State: "accepted"}})
		target.LastLandedHead = "landed-head"
		if err := env.svc.store.updateTarget(env.db, target); err != nil {
			t.Fatalf("seeding last_landed_head: %v", err)
		}
		resp, err := env.svc.Cancel(context.Background(), CancelRequest{
			ID:          segs[0].ID,
			Reason:      "rollback",
			RequestedBy: "ops",
		})
		if err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if resp.NextBase != "landed-head" {
			t.Errorf("response next_base = %q, want landed-head", resp.NextBase)
		}
		events := tickEvents(t, env, "main")
		if len(events) != 1 || events[0].NextBase != "landed-head" {
			t.Errorf("events = %+v, want next_base landed-head", events)
		}
		row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
		if err != nil || !found {
			t.Fatalf("loading target: found=%v err=%v", found, err)
		}
		if row.NextBase != "landed-head" {
			t.Errorf("target next_base = %q, want landed-head", row.NextBase)
		}
	})

	t.Run("falls back to target head when last landed head is empty", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.start(t)
		target, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{{State: "accepted"}})
		target.LastLandedHead = ""
		if err := env.svc.store.updateTarget(env.db, target); err != nil {
			t.Fatalf("clearing last_landed_head: %v", err)
		}
		resp, err := env.svc.Cancel(context.Background(), CancelRequest{
			ID:          segs[0].ID,
			Reason:      "rollback",
			RequestedBy: "ops",
		})
		if err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if resp.NextBase != "target-head" {
			t.Errorf("response next_base = %q, want target-head", resp.NextBase)
		}
	})
}

// TestCancelContextEndedReturnsBase500 checks that a canceled or expired context returns the base 500 problem.
func TestCancelContextEndedReturnsBase500(t *testing.T) {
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
			_, segs := cancelSeedQueue(t, env, "target-head", []cancelSegmentSpec{{State: "checking"}})
			ctx, cancel := tc.ctx()
			defer cancel()
			_, err := env.svc.Cancel(ctx, CancelRequest{ID: segs[0].ID, RequestedBy: "engineer/session-a"})
			if err == nil {
				t.Fatal("Cancel with an ended context succeeded")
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
