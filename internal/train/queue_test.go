package train

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

const queueTestRepo = "acme/app"

func queueTestSeedTarget(t *testing.T, db *gorm.DB, st *store, repo, target, head string) targetRow {
	t.Helper()
	row := targetRow{
		Repo:           repo,
		Target:         target,
		TargetHead:     head,
		NextBase:       head,
		LastLandedHead: head,
		Updated:        storeTestBaseTime,
	}
	if err := st.createTarget(db, row); err != nil {
		t.Fatalf("creating target %s/%s: %v", repo, target, err)
	}
	return row
}

func queueTestNewSegment(repo, target, branch, head, state string) segmentRow {
	row := storeTestSegmentRow(repo, target, branch)
	row.Head = head
	row.State = state
	return row
}

func queueTestInsertSegment(t *testing.T, db *gorm.DB, st *store, row segmentRow) segmentRow {
	t.Helper()
	if err := st.insertSegment(db, &row); err != nil {
		t.Fatalf("inserting segment %s: %v", row.Branch, err)
	}
	return row
}

func queueTestInsertRun(t *testing.T, db *gorm.DB, st *store, row runRow) runRow {
	t.Helper()
	supportInsertRun(t, db, st, &row)
	return row
}

func queueTestVoid(t *testing.T, db *gorm.DB, st *store, repo string, req voidRequest) (voidOutcome, []Event, int64, error) {
	t.Helper()
	var outcome voidOutcome
	var events []Event
	var cursor int64
	err := db.Transaction(func(tx *gorm.DB) error {
		batch := &eventBatch{}
		var err error
		outcome, err = voidSegmentsTx(context.Background(), tx, st, repo, batch, req)
		if err != nil {
			return err
		}
		events, cursor, err = st.appendEvents(tx, repo, req.Target.Target, batch.drafts)
		return err
	})
	return outcome, events, cursor, err
}

func queueTestStoredPayloads(t *testing.T, db *gorm.DB, repo, target string) []map[string]any {
	t.Helper()
	var rows []eventRow
	if err := db.Table("events").
		Where("repo = ? AND target = ?", repo, target).
		Order("id ASC").
		Find(&rows).Error; err != nil {
		t.Fatalf("reading stored events: %v", err)
	}
	payloads := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		var fields map[string]any
		if err := json.Unmarshal([]byte(row.Payload), &fields); err != nil {
			t.Fatalf("decoding stored payload for event %d: %v", row.ID, err)
		}
		payloads = append(payloads, fields)
	}
	return payloads
}

func queueTestCount(t *testing.T, db *gorm.DB, table string, query string, args ...any) int64 {
	t.Helper()
	var count int64
	sql := fmt.Sprintf("SELECT COUNT(*) FROM %s", table)
	if query != "" {
		sql += " WHERE " + query
	}
	if err := db.Raw(sql, args...).Row().Scan(&count); err != nil {
		t.Fatalf("counting %s: %v", table, err)
	}
	return count
}

// TestQueueNextBaseAndPosition checks next-base selection and open positions for empty, single and multiple segments.
func TestQueueNextBaseAndPosition(t *testing.T) {
	target := targetRow{TargetHead: "target-head", LastLandedHead: "landed-head"}
	cases := []struct {
		name string
		open []segmentRow
		want string
	}{
		{"empty queue", nil, "target-head"},
		{"single segment", []segmentRow{{ID: 5, Head: "head-5"}}, "head-5"},
		{"multiple segments", []segmentRow{{ID: 5, Head: "head-5"}, {ID: 8, Head: "head-8"}, {ID: 10, Head: "head-10"}}, "head-10"},
		{"unsorted input", []segmentRow{{ID: 10, Head: "head-10"}, {ID: 5, Head: "head-5"}, {ID: 8, Head: "head-8"}}, "head-10"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := nextBaseFor(target, tc.open); got != tc.want {
				t.Errorf("nextBaseFor(%s) = %q, want %q", tc.name, got, tc.want)
			}
		})
	}

	open := []segmentRow{{ID: 4, Head: "head-4"}, {ID: 9, Head: "head-9"}, {ID: 15, Head: "head-15"}}
	positions := []struct {
		id   int64
		want int
	}{
		{4, 1},
		{9, 2},
		{15, 3},
		{5, 0},
		{99, 0},
	}
	for _, tc := range positions {
		if got := openPosition(open, tc.id); got != tc.want {
			t.Errorf("openPosition(open, %d) = %d, want %d", tc.id, got, tc.want)
		}
	}
	if got := openPosition(nil, 1); got != 0 {
		t.Errorf("openPosition(empty, 1) = %d, want 0", got)
	}
}

// TestVoidSegmentsTxCascade checks that voiding from a middle segment voids it and every later segment with shared event fields.
func TestVoidSegmentsTxCascade(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	target := queueTestSeedTarget(t, db, st, queueTestRepo, "main", "head-0")
	seg1 := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/1", "head-1", "accepted"))
	seg2 := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/2", "head-2", "checking"))
	seg3 := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/3", "head-3", "passed"))
	seg4 := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/4", "head-4", "failed"))
	voidedAt := storeTestBaseTime.Add(5 * time.Minute)
	req := voidRequest{
		Target:        target,
		FromID:        seg2.ID,
		VoidedAt:      voidedAt,
		TargetReason:  "cancelled",
		NextReason:    "superseded",
		ReasonDetail:  "target moved; rebuilding",
		By:            "engineer/session-b",
		FinalNextBase: seg1.Head,
		Why:           "target moved; rebuilding",
	}
	outcome, events, cursor, err := queueTestVoid(t, db, st, queueTestRepo, req)
	if err != nil {
		t.Fatalf("voidSegmentsTx: %v", err)
	}
	wantIDs := []int64{seg2.ID, seg3.ID, seg4.ID}
	if !reflect.DeepEqual(outcome.VoidedSegments, wantIDs) {
		t.Errorf("voided segments = %v, want %v", outcome.VoidedSegments, wantIDs)
	}
	if outcome.NextBase != seg1.Head {
		t.Errorf("outcome next_base = %q, want %q", outcome.NextBase, seg1.Head)
	}
	if len(outcome.ActionIDs) != 0 {
		t.Errorf("outcome action IDs = %v, want none", outcome.ActionIDs)
	}
	if len(events) != 3 || cursor != 3 {
		t.Fatalf("events = %d cursor = %d, want 3 and 3", len(events), cursor)
	}
	if ids := storeTestEventIDs(t, events); !reflect.DeepEqual(ids, []int64{1, 2, 3}) {
		t.Errorf("event ids = %v, want [1 2 3]", ids)
	}

	segments := []segmentRow{seg2, seg3, seg4}
	reasons := []string{"cancelled", "superseded", "superseded"}
	for i, event := range events {
		segment := segments[i]
		if event.Type != "segment_voided" || event.Target != "main" || event.SchemaVersion != 1 {
			t.Errorf("event %d header = %+v", i, event)
		}
		if event.SegmentID != segment.ID || event.Branch != segment.Branch || event.Head != segment.Head {
			t.Errorf("event %d locator = %+v, want segment %+v", i, event, segment)
		}
		if event.Reason != reasons[i] || event.ReasonDetail != req.ReasonDetail || event.By != req.By {
			t.Errorf("event %d reason/detail/by = %q/%q/%q, want %q/%q/%q", i, event.Reason, event.ReasonDetail, event.By, reasons[i], req.ReasonDetail, req.By)
		}
		if event.NextBase != seg1.Head {
			t.Errorf("event %d next_base = %q, want %q", i, event.NextBase, seg1.Head)
		}
		if !event.At.Equal(voidedAt) {
			t.Errorf("event %d at = %v, want %v", i, event.At, voidedAt)
		}
	}

	payloads := queueTestStoredPayloads(t, db, queueTestRepo, "main")
	if len(payloads) != 3 {
		t.Fatalf("stored payloads = %d, want 3", len(payloads))
	}
	wantKeys := []string{"branch", "by", "head", "next_base", "reason", "reason_detail", "schema_version", "segment_id", "target"}
	for i, payload := range payloads {
		for _, key := range wantKeys {
			if _, ok := payload[key]; !ok {
				t.Errorf("payload %d is missing key %q: %v", i, key, payload)
			}
		}
		segment := segments[i]
		if payload["target"] != "main" || payload["schema_version"] != float64(1) {
			t.Errorf("payload %d header = %v", i, payload)
		}
		if payload["segment_id"] != float64(segment.ID) || payload["branch"] != segment.Branch || payload["head"] != segment.Head {
			t.Errorf("payload %d locator = %v, want segment %+v", i, payload, segment)
		}
		if payload["reason"] != reasons[i] || payload["reason_detail"] != req.ReasonDetail || payload["by"] != req.By || payload["next_base"] != seg1.Head {
			t.Errorf("payload %d fields = %v", i, payload)
		}
	}

	gotTarget, ok, err := st.targetByKey(db, queueTestRepo, "main")
	if err != nil || !ok {
		t.Fatalf("targetByKey: ok=%v err=%v", ok, err)
	}
	if gotTarget.NextBase != seg1.Head {
		t.Errorf("target next_base = %q, want %q", gotTarget.NextBase, seg1.Head)
	}
	if gotTarget.TargetHead != "head-0" || gotTarget.LastCursor != cursor {
		t.Errorf("target head/cursor = %q/%d, want head-0/%d", gotTarget.TargetHead, gotTarget.LastCursor, cursor)
	}

	open, err := st.openSegments(db, queueTestRepo, "main")
	if err != nil {
		t.Fatalf("openSegments: %v", err)
	}
	if len(open) != 1 || open[0].ID != seg1.ID || open[0].State != "accepted" || open[0].Ended != nil || open[0].Why != "" {
		t.Errorf("open segments after cascade = %+v, want only unchanged segment %d", open, seg1.ID)
	}
	for i, original := range segments {
		got, ok, err := st.segmentByID(db, original.ID)
		if err != nil || !ok {
			t.Fatalf("segmentByID(%d): ok=%v err=%v", original.ID, ok, err)
		}
		if got.State != "voided" || got.Why != req.Why {
			t.Errorf("voided segment %d state/why = %q/%q, want voided/%q", i, got.State, got.Why, req.Why)
		}
		if got.Ended == nil || !got.Ended.Equal(voidedAt) || got.Ended.Location() != time.UTC {
			t.Errorf("voided segment %d ended = %v, want %v in UTC", i, got.Ended, voidedAt)
		}
		if got.Branch != original.Branch || got.Base != original.Base || got.Head != original.Head || got.Kind != original.Kind || got.RequestedBy != original.RequestedBy {
			t.Errorf("voided segment %d lost immutable fields: got %+v want %+v", i, got, original)
		}
		if !got.AcceptedAt.Equal(original.AcceptedAt) {
			t.Errorf("voided segment %d accepted_at = %v, want %v", i, got.AcceptedAt, original.AcceptedAt)
		}
	}
}

// TestVoidAutomaticPath checks the system path records empty reason_detail and system actor on every voided segment.
func TestVoidAutomaticPath(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	target := queueTestSeedTarget(t, db, st, queueTestRepo, "main", "head-0")
	seg1 := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/1", "head-1", "accepted"))
	seg2 := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/2", "head-2", "accepted"))
	voidedAt := storeTestBaseTime.Add(10 * time.Minute)
	req := voidRequest{
		Target:        target,
		FromID:        seg1.ID,
		VoidedAt:      voidedAt,
		TargetReason:  "target_changed",
		NextReason:    "target_changed",
		ReasonDetail:  "",
		By:            "system",
		FinalNextBase: "new-target-head",
		Why:           "",
	}
	outcome, events, _, err := queueTestVoid(t, db, st, queueTestRepo, req)
	if err != nil {
		t.Fatalf("voidSegmentsTx automatic: %v", err)
	}
	wantIDs := []int64{seg1.ID, seg2.ID}
	if !reflect.DeepEqual(outcome.VoidedSegments, wantIDs) {
		t.Errorf("voided segments = %v, want %v", outcome.VoidedSegments, wantIDs)
	}
	if outcome.NextBase != "new-target-head" {
		t.Errorf("outcome next_base = %q, want new-target-head", outcome.NextBase)
	}
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	for i, event := range events {
		if event.Reason != "target_changed" || event.By != "system" || event.ReasonDetail != "" || event.NextBase != "new-target-head" {
			t.Errorf("event %d = reason %q by %q detail %q next_base %q", i, event.Reason, event.By, event.ReasonDetail, event.NextBase)
		}
	}
	payloads := queueTestStoredPayloads(t, db, queueTestRepo, "main")
	if len(payloads) != 2 {
		t.Fatalf("stored payloads = %d, want 2", len(payloads))
	}
	for i, payload := range payloads {
		detail, ok := payload["reason_detail"]
		if !ok {
			t.Errorf("payload %d is missing reason_detail: %v", i, payload)
		}
		if detail != "" {
			t.Errorf("payload %d reason_detail = %v, want empty string", i, detail)
		}
		if payload["by"] != "system" || payload["next_base"] != "new-target-head" || payload["target"] != "main" || payload["schema_version"] != float64(1) {
			t.Errorf("payload %d = %v", i, payload)
		}
	}
	open, err := st.openSegments(db, queueTestRepo, "main")
	if err != nil {
		t.Fatalf("openSegments: %v", err)
	}
	if len(open) != 0 {
		t.Errorf("open segments after voiding all = %+v, want none", open)
	}
	gotTarget, _, err := st.targetByKey(db, queueTestRepo, "main")
	if err != nil {
		t.Fatalf("targetByKey: %v", err)
	}
	if gotTarget.NextBase != "new-target-head" {
		t.Errorf("target next_base = %q, want new-target-head", gotTarget.NextBase)
	}
	if actions := queueTestCount(t, db, "actions", ""); actions != 0 {
		t.Errorf("actions = %d for segments without checks, want 0", actions)
	}
	if len(outcome.ActionIDs) != 0 {
		t.Errorf("outcome action IDs = %v, want none", outcome.ActionIDs)
	}
}

// TestVoidSegmentsTxActions checks pending close and cancel intents for segments with check requests and unended runs only.
func TestVoidSegmentsTxActions(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	target := queueTestSeedTarget(t, db, st, queueTestRepo, "main", "head-0")

	segA := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/a", "head-a", "accepted"))
	prB := 101
	rowB := queueTestNewSegment(queueTestRepo, "main", "train/main/b", "head-b", "checking")
	rowB.CheckPR = &prB
	segB := queueTestInsertSegment(t, db, st, rowB)
	prC := 202
	rowC := queueTestNewSegment(queueTestRepo, "main", "train/main/c", "head-c", "passed")
	rowC.CheckPR = &prC
	segC := queueTestInsertSegment(t, db, st, rowC)
	segD := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/d", "head-d", "failed"))
	segE := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/e", "head-e", "accepted"))

	endedAt := storeTestBaseTime.Add(2 * time.Minute)
	queueTestInsertRun(t, db, st, runRow{SegmentID: segB.ID, GitHubRunID: 9000, RunAttempt: 1, URL: "https://example.test/runs/9000", Ended: &endedAt, Verdict: "passed"})
	queueTestInsertRun(t, db, st, runRow{SegmentID: segB.ID, GitHubRunID: 9001, RunAttempt: 1, URL: "https://example.test/runs/9001"})
	queueTestInsertRun(t, db, st, runRow{SegmentID: segB.ID, GitHubRunID: 9002, RunAttempt: 1, URL: "https://example.test/runs/9002"})
	queueTestInsertRun(t, db, st, runRow{SegmentID: segC.ID, GitHubRunID: 9003, RunAttempt: 1, URL: "https://example.test/runs/9003", Ended: &endedAt, Verdict: "passed"})
	queueTestInsertRun(t, db, st, runRow{SegmentID: segD.ID, GitHubRunID: 9004, RunAttempt: 1, URL: "https://example.test/runs/9004"})

	voidedAt := storeTestBaseTime.Add(15 * time.Minute)
	req := voidRequest{
		Target:        target,
		FromID:        segA.ID,
		VoidedAt:      voidedAt,
		TargetReason:  "cancelled",
		NextReason:    "superseded",
		ReasonDetail:  "withdrawing the segment",
		By:            "engineer/session-a",
		FinalNextBase: target.TargetHead,
		Why:           "withdrawing the segment",
	}
	outcome, _, _, err := queueTestVoid(t, db, st, queueTestRepo, req)
	if err != nil {
		t.Fatalf("voidSegmentsTx actions: %v", err)
	}
	wantVoided := []int64{segA.ID, segB.ID, segC.ID, segD.ID, segE.ID}
	if !reflect.DeepEqual(outcome.VoidedSegments, wantVoided) {
		t.Errorf("voided segments = %v, want %v", outcome.VoidedSegments, wantVoided)
	}

	var actions []actionRow
	if err := db.Table("actions").Order("id ASC").Find(&actions).Error; err != nil {
		t.Fatalf("reading actions: %v", err)
	}
	type expectedAction struct {
		kind   string
		intent string
	}
	want := []expectedAction{
		{"close_check_request", `{"number":101,"branch":"train/main/b","head":"head-b"}`},
		{"cancel_run", fmt.Sprintf(`{"run_id":9001,"segment_id":%d}`, segB.ID)},
		{"cancel_run", fmt.Sprintf(`{"run_id":9002,"segment_id":%d}`, segB.ID)},
		{"close_check_request", `{"number":202,"branch":"train/main/c","head":"head-c"}`},
		{"cancel_run", fmt.Sprintf(`{"run_id":9004,"segment_id":%d}`, segD.ID)},
	}
	if len(actions) != len(want) {
		t.Fatalf("actions = %d (%+v), want %d", len(actions), actions, len(want))
	}
	wantActionIDs := make([]int64, 0, len(actions))
	for _, action := range actions {
		wantActionIDs = append(wantActionIDs, action.ID)
	}
	if !reflect.DeepEqual(outcome.ActionIDs, wantActionIDs) {
		t.Errorf("outcome action IDs = %v, want %v", outcome.ActionIDs, wantActionIDs)
	}
	for i, action := range actions {
		if action.Kind != want[i].kind || action.Intent != want[i].intent {
			t.Errorf("action %d = kind %q intent %q, want kind %q intent %q", i, action.Kind, action.Intent, want[i].kind, want[i].intent)
		}
		if action.Repo != queueTestRepo || action.Target != "main" {
			t.Errorf("action %d target = %s/%s, want %s/main", i, action.Repo, action.Target, queueTestRepo)
		}
		if action.Status != "pending" || action.Result != "" || action.Finished != nil {
			t.Errorf("action %d status/result/finished = %q/%q/%v, want pending/\"\"/nil", i, action.Status, action.Result, action.Finished)
		}
		if !action.Created.Equal(voidedAt) || action.Created.Location() != time.UTC {
			t.Errorf("action %d created = %v, want %v in UTC", i, action.Created, voidedAt)
		}
		if action.Kind == "delete_branch" {
			t.Errorf("action %d is delete_branch, want no branch deletion for voiding", i)
		}
	}
	if count := queueTestCount(t, db, "actions", "kind = ?", "delete_branch"); count != 0 {
		t.Errorf("delete_branch actions = %d, want 0", count)
	}
}

// TestVoidSegmentsTxRollback checks failed transactions leave no segment state, action, event or target change.
func TestVoidSegmentsTxRollback(t *testing.T) {
	t.Run("event append failure", func(t *testing.T) {
		db := newStoreTestDB(t)
		st := newStore(db)
		target := queueTestSeedTarget(t, db, st, queueTestRepo, "main", "head-0")
		pr := 101
		row := queueTestNewSegment(queueTestRepo, "main", "train/main/1", "head-1", "checking")
		row.CheckPR = &pr
		seg := queueTestInsertSegment(t, db, st, row)
		queueTestInsertRun(t, db, st, runRow{SegmentID: seg.ID, GitHubRunID: 9100, RunAttempt: 1})

		req := voidRequest{
			Target:        target,
			FromID:        seg.ID,
			VoidedAt:      storeTestBaseTime.Add(5 * time.Minute),
			TargetReason:  "cancelled",
			NextReason:    "superseded",
			ReasonDetail:  strings.Repeat("x", storeMaxEventBytes+1),
			By:            "engineer/session-b",
			FinalNextBase: target.TargetHead,
			Why:           "oversized",
		}
		if _, _, _, err := queueTestVoid(t, db, st, queueTestRepo, req); err == nil {
			t.Fatal("voidSegmentsTx with an oversized event succeeded, want an error")
		}
		queueTestAssertUnchanged(t, db, st, target, seg)
	})

	t.Run("caller rollback after append", func(t *testing.T) {
		db := newStoreTestDB(t)
		st := newStore(db)
		target := queueTestSeedTarget(t, db, st, queueTestRepo, "main", "head-0")
		pr := 202
		row := queueTestNewSegment(queueTestRepo, "main", "train/main/1", "head-1", "checking")
		row.CheckPR = &pr
		seg := queueTestInsertSegment(t, db, st, row)
		queueTestInsertRun(t, db, st, runRow{SegmentID: seg.ID, GitHubRunID: 9200, RunAttempt: 1})

		sentinel := errors.New("rollback after append")
		req := voidRequest{
			Target:        target,
			FromID:        seg.ID,
			VoidedAt:      storeTestBaseTime.Add(6 * time.Minute),
			TargetReason:  "cancelled",
			NextReason:    "superseded",
			ReasonDetail:  "rolled back",
			By:            "engineer/session-b",
			FinalNextBase: target.TargetHead,
			Why:           "rolled back",
		}
		err := db.Transaction(func(tx *gorm.DB) error {
			batch := &eventBatch{}
			if _, err := voidSegmentsTx(context.Background(), tx, st, queueTestRepo, batch, req); err != nil {
				return err
			}
			if _, _, err := st.appendEvents(tx, queueTestRepo, "main", batch.drafts); err != nil {
				return err
			}
			return sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("transaction error = %v, want %v", err, sentinel)
		}
		queueTestAssertUnchanged(t, db, st, target, seg)
	})

	t.Run("missing target", func(t *testing.T) {
		db := newStoreTestDB(t)
		st := newStore(db)
		target := queueTestSeedTarget(t, db, st, queueTestRepo, "main", "head-0")
		seg := queueTestInsertSegment(t, db, st, queueTestNewSegment(queueTestRepo, "main", "train/main/1", "head-1", "accepted"))
		req := voidRequest{
			Target:        targetRow{Repo: queueTestRepo, Target: "missing"},
			FromID:        seg.ID,
			VoidedAt:      storeTestBaseTime.Add(7 * time.Minute),
			TargetReason:  "cancelled",
			NextReason:    "superseded",
			By:            "engineer/session-b",
			FinalNextBase: "unused",
		}
		if _, _, _, err := queueTestVoid(t, db, st, queueTestRepo, req); err == nil {
			t.Fatal("voidSegmentsTx for a missing target succeeded, want an error")
		}
		gotTarget, ok, err := st.targetByKey(db, queueTestRepo, "main")
		if err != nil || !ok {
			t.Fatalf("targetByKey: ok=%v err=%v", ok, err)
		}
		if gotTarget.NextBase != target.TargetHead {
			t.Errorf("main target next_base = %q, want %q", gotTarget.NextBase, target.TargetHead)
		}
		got, ok, err := st.segmentByID(db, seg.ID)
		if err != nil || !ok {
			t.Fatalf("segmentByID: ok=%v err=%v", ok, err)
		}
		if got.State != "accepted" || got.Ended != nil || got.Why != "" {
			t.Errorf("segment changed by missing-target failure: %+v", got)
		}
		if actions := queueTestCount(t, db, "actions", ""); actions != 0 {
			t.Errorf("actions after missing-target failure = %d, want 0", actions)
		}
		if events := queueTestCount(t, db, "events", ""); events != 0 {
			t.Errorf("events after missing-target failure = %d, want 0", events)
		}
	})
}

func queueTestAssertUnchanged(t *testing.T, db *gorm.DB, st *store, target targetRow, seg segmentRow) {
	t.Helper()
	gotTarget, ok, err := st.targetByKey(db, queueTestRepo, "main")
	if err != nil || !ok {
		t.Fatalf("targetByKey after rollback: ok=%v err=%v", ok, err)
	}
	if gotTarget.NextBase != target.NextBase || gotTarget.LastCursor != 0 {
		t.Errorf("target after rollback next_base/cursor = %q/%d, want %q/0", gotTarget.NextBase, gotTarget.LastCursor, target.NextBase)
	}
	gotSeg, ok, err := st.segmentByID(db, seg.ID)
	if err != nil || !ok {
		t.Fatalf("segmentByID after rollback: ok=%v err=%v", ok, err)
	}
	if gotSeg.State != seg.State || gotSeg.Ended != nil || gotSeg.Why != "" {
		t.Errorf("segment after rollback = %+v, want unchanged %s row", gotSeg, seg.State)
	}
	if actions := queueTestCount(t, db, "actions", ""); actions != 0 {
		t.Errorf("actions after rollback = %d, want 0", actions)
	}
	if events := queueTestCount(t, db, "events", ""); events != 0 {
		t.Errorf("events after rollback = %d, want 0", events)
	}
}
