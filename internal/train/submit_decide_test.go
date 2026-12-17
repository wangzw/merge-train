package train

import (
	"database/sql"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

func TestDecideSubmitTable(t *testing.T) {
	sha := func(c byte) string { return strings.Repeat(string(c), 40) }
	base := sha('1')
	head1 := sha('2')
	head2 := sha('3')
	head3 := sha('4')
	other := sha('9')

	target := targetRow{
		Repo:           "acme/app",
		Target:         "main",
		TargetHead:     base,
		NextBase:       base,
		LastLandedHead: base,
		Updated:        supportTestTime,
	}
	seg1 := segmentRow{
		ID: 11, Repo: "acme/app", Target: "main", Branch: "train/main/1", Kind: "segment",
		Base: base, Head: head1, State: "accepted", AcceptedAt: supportTestTime,
	}
	seg2 := segmentRow{
		ID: 12, Repo: "acme/app", Target: "main", Branch: "train/main/2", Kind: "segment",
		Base: head1, Head: head2, State: "accepted", AcceptedAt: supportTestTime,
	}
	seg3 := segmentRow{
		ID: 13, Repo: "acme/app", Target: "main", Branch: "train/main/3", Kind: "segment",
		Base: head2, Head: head3, State: "accepted", AcceptedAt: supportTestTime,
	}
	open12 := []segmentRow{seg1, seg2}
	open123 := []segmentRow{seg1, seg2, seg3}
	brokenTarget := target
	brokenTarget.BrokenAt = supportTimePtr(supportTestTime)
	brokenTarget.BrokenHead = base
	pausedTarget := target
	pausedTarget.Paused = true
	pausedTarget.PausedSince = supportTimePtr(supportTestTime)
	brokenPausedTarget := brokenTarget
	brokenPausedTarget.Paused = true

	normalReq := func(baseRef, head string) SubmitRequest {
		return SubmitRequest{
			Target: "main", Branch: "train/main/new", Head: head, Base: baseRef,
			RequestedBy: "dev", Mode: submitModeNormal,
		}
	}
	urgentReq := func(baseRef, head, reason string) SubmitRequest {
		return SubmitRequest{
			Target: "main", Branch: "train/main/urgent", Head: head, Base: baseRef,
			RequestedBy: "dev", Mode: submitModeUrgent, Reason: reason,
		}
	}
	sameBranchSegment := func(seg segmentRow) *segmentRow { return &seg }
	urgentSeg := seg1
	urgentSeg.Kind = "urgent"
	sameTargetDifferentMode := seg1
	sameTargetDifferentMode.Kind = "urgent"
	otherTargetBranch := seg1
	otherTargetBranch.Target = "other"
	sameTargetDifferentHead := seg1
	sameTargetDifferentHead.Head = head2
	otherTargetUrgent := seg1
	otherTargetUrgent.Target = "other"

	type testCase struct {
		name           string
		target         targetRow
		open           []segmentRow
		sameBranch     *segmentRow
		undecided      *segmentRow
		req            SubmitRequest
		mode           string
		capacity       int
		wantReplayID   int64
		wantVoidFromID int64
		wantStatus     int
		wantCode       string
		wantTitle      string
		wantDetail     string
		wantExt        problem.Extensions
		wantUnknownID  int64
	}

	cases := []testCase{
		{
			name:         "normal replay",
			target:       target,
			sameBranch:   sameBranchSegment(seg1),
			req:          SubmitRequest{Target: "main", Branch: seg1.Branch, Head: head1, Base: other, RequestedBy: "dev", Mode: submitModeNormal},
			mode:         submitModeNormal,
			capacity:     4,
			wantReplayID: seg1.ID,
		},
		{
			name:         "urgent replay precedes reason validation",
			target:       target,
			sameBranch:   sameBranchSegment(urgentSeg),
			req:          SubmitRequest{Target: "main", Branch: seg1.Branch, Head: head1, Base: base, RequestedBy: "dev", Mode: submitModeUrgent},
			mode:         submitModeUrgent,
			capacity:     4,
			wantReplayID: seg1.ID,
		},
		{
			name:       "same branch in same target with a different mode",
			target:     target,
			open:       []segmentRow{sameTargetDifferentMode},
			sameBranch: sameBranchSegment(sameTargetDifferentMode),
			req:        SubmitRequest{Target: "main", Branch: seg1.Branch, Head: head1, Base: other, RequestedBy: "dev", Mode: submitModeNormal},
			mode:       submitModeNormal,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "conflict",
			wantTitle:  "branch is already in flight",
			wantDetail: "branch already has an open segment with a different mode",
			wantExt:    problem.Extensions{"branch_in_flight": seg1.ID},
		},
		{
			name:       "same branch in same target with a different head precedes stale base",
			target:     pausedTarget,
			open:       []segmentRow{sameTargetDifferentHead},
			sameBranch: sameBranchSegment(sameTargetDifferentHead),
			req:        SubmitRequest{Target: "main", Branch: seg1.Branch, Head: head1, Base: other, RequestedBy: "dev", Mode: submitModeNormal},
			mode:       submitModeNormal,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "conflict",
			wantTitle:  "branch is already in flight",
			wantDetail: "branch already has an open segment",
			wantExt:    problem.Extensions{"branch_in_flight": sameTargetDifferentHead.ID},
		},
		{
			name:       "same branch in another target normal",
			target:     target,
			sameBranch: sameBranchSegment(otherTargetBranch),
			req:        SubmitRequest{Target: "main", Branch: seg1.Branch, Head: head1, Base: other, RequestedBy: "dev", Mode: submitModeNormal},
			mode:       submitModeNormal,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "conflict",
			wantTitle:  "branch is already in flight",
			wantDetail: "branch already has an open segment",
			wantExt:    problem.Extensions{"branch_in_flight": otherTargetBranch.ID},
		},
		{
			name:       "same branch in another target urgent carries extensions from passed target and open segments",
			target:     target,
			open:       []segmentRow{seg1, seg2},
			sameBranch: sameBranchSegment(otherTargetUrgent),
			req:        urgentReq(head1, head1, ""),
			mode:       submitModeUrgent,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "conflict",
			wantTitle:  "branch is already in flight",
			wantDetail: "branch already has an open segment",
			wantExt: problem.Extensions{
				"next_base":        head2,
				"insert_points":    []string{base, head1, head2},
				"branch_in_flight": otherTargetUrgent.ID,
			},
		},
		{
			name:       "normal base is stale",
			target:     target,
			open:       []segmentRow{seg1},
			req:        normalReq(other, head2),
			mode:       submitModeNormal,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "conflict",
			wantTitle:  "base is stale",
			wantDetail: "base must equal next_base",
			wantExt: problem.Extensions{
				"next_base":           head1,
				"current_target_head": base,
			},
		},
		{
			name:       "normal broken target",
			target:     brokenTarget,
			req:        normalReq(base, head1),
			mode:       submitModeNormal,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "invalid-state",
			wantTitle:  "target is broken",
			wantDetail: "target is broken and does not accept normal submissions",
		},
		{
			name:       "normal broken precedes paused",
			target:     brokenPausedTarget,
			req:        normalReq(base, head1),
			mode:       submitModeNormal,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "invalid-state",
			wantTitle:  "target is broken",
			wantDetail: "target is broken and does not accept normal submissions",
		},
		{
			name:       "normal paused target",
			target:     pausedTarget,
			open:       []segmentRow{seg1},
			req:        normalReq(head1, head2),
			mode:       submitModeNormal,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "invalid-state",
			wantTitle:  "target is paused",
			wantDetail: "target is paused",
		},
		{
			name:       "normal capacity reached",
			target:     target,
			open:       open12,
			req:        normalReq(head2, head3),
			mode:       submitModeNormal,
			capacity:   2,
			wantStatus: 409,
			wantCode:   "conflict",
			wantTitle:  "train capacity reached",
			wantDetail: "open segments have reached train_capacity",
			wantExt:    problem.Extensions{"capacity": 2},
		},
		{
			name:           "normal accepts and ignores undecided segment",
			target:         target,
			open:           []segmentRow{seg1},
			undecided:      sameBranchSegment(seg1),
			req:            normalReq(head1, head2),
			mode:           submitModeNormal,
			capacity:       4,
			wantVoidFromID: 0,
		},
		{
			name:       "urgent reason required",
			target:     pausedTarget,
			open:       []segmentRow{seg1},
			req:        urgentReq(other, head2, "   "),
			mode:       submitModeUrgent,
			capacity:   4,
			wantStatus: 400,
			wantCode:   "invalid-request",
			wantTitle:  "invalid request",
			wantDetail: "reason is required for urgent mode",
		},
		{
			name:       "urgent reason length limit",
			target:     target,
			req:        urgentReq(other, head1, strings.Repeat("x", submitMaxReasonBytes+1)),
			mode:       submitModeUrgent,
			capacity:   4,
			wantStatus: 400,
			wantCode:   "invalid-request",
			wantTitle:  "invalid request",
			wantDetail: "reason must be at most 1024 bytes",
		},
		{
			name:       "urgent paused target",
			target:     pausedTarget,
			open:       []segmentRow{seg1},
			req:        urgentReq(base, head2, "hotfix"),
			mode:       submitModeUrgent,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "invalid-state",
			wantTitle:  "target is paused",
			wantDetail: "target is paused",
		},
		{
			name:       "urgent base is not an insert point",
			target:     target,
			open:       []segmentRow{seg1, seg2},
			req:        urgentReq(other, head3, "hotfix"),
			mode:       submitModeUrgent,
			capacity:   4,
			wantStatus: 409,
			wantCode:   "conflict",
			wantTitle:  "base is not an insert point",
			wantDetail: "urgent base must be the target head or the head of an open segment",
			wantExt: problem.Extensions{
				"next_base":     head2,
				"insert_points": []string{base, head1, head2},
			},
		},
		{
			name:       "urgent base check precedes capacity and undecided",
			target:     target,
			open:       []segmentRow{seg1},
			undecided:  sameBranchSegment(seg1),
			req:        urgentReq(other, head2, "hotfix"),
			mode:       submitModeUrgent,
			capacity:   0,
			wantStatus: 409,
			wantCode:   "conflict",
			wantTitle:  "base is not an insert point",
			wantDetail: "urgent base must be the target head or the head of an open segment",
			wantExt: problem.Extensions{
				"next_base":     head1,
				"insert_points": []string{base, head1},
			},
		},
		{
			name:       "urgent capacity precedes undecided",
			target:     target,
			open:       open12,
			undecided:  sameBranchSegment(seg2),
			req:        urgentReq(head1, head3, "hotfix"),
			mode:       submitModeUrgent,
			capacity:   1,
			wantStatus: 409,
			wantCode:   "conflict",
			wantTitle:  "train capacity reached",
			wantDetail: "urgent insert would exceed train_capacity",
			wantExt: problem.Extensions{
				"next_base":     head2,
				"insert_points": []string{base, head1, head2},
				"capacity":      1,
			},
		},
		{
			name:          "urgent undecided segment starts the void range",
			target:        target,
			open:          open123,
			undecided:     sameBranchSegment(seg1),
			req:           urgentReq(base, head3, "hotfix"),
			mode:          submitModeUrgent,
			capacity:      4,
			wantStatus:    409,
			wantCode:      "invalid-state",
			wantTitle:     "landing result is unknown",
			wantUnknownID: seg1.ID,
		},
		{
			name:          "urgent undecided segment immediately after insertion point",
			target:        target,
			open:          open123,
			undecided:     sameBranchSegment(seg2),
			req:           urgentReq(head1, head3, "hotfix"),
			mode:          submitModeUrgent,
			capacity:      4,
			wantStatus:    409,
			wantCode:      "invalid-state",
			wantTitle:     "landing result is unknown",
			wantUnknownID: seg2.ID,
		},
		{
			name:           "urgent undecided segment at insertion point survives",
			target:         target,
			open:           open12,
			undecided:      sameBranchSegment(seg1),
			req:            urgentReq(head1, head3, "hotfix"),
			mode:           submitModeUrgent,
			capacity:       4,
			wantVoidFromID: seg2.ID,
		},
		{
			name:           "urgent insert at target head voids all open segments",
			target:         target,
			open:           open12,
			req:            urgentReq(base, head3, "hotfix"),
			mode:           submitModeUrgent,
			capacity:       4,
			wantVoidFromID: seg1.ID,
		},
		{
			name:           "urgent insert in the middle voids later segments",
			target:         target,
			open:           open123,
			req:            urgentReq(head1, other, "hotfix"),
			mode:           submitModeUrgent,
			capacity:       4,
			wantVoidFromID: seg2.ID,
		},
		{
			name:           "urgent insert at last segment head voids none",
			target:         target,
			open:           open12,
			req:            urgentReq(head2, head3, "hotfix"),
			mode:           submitModeUrgent,
			capacity:       4,
			wantVoidFromID: 0,
		},
		{
			name:           "urgent insert into empty queue",
			target:         target,
			req:            urgentReq(base, head1, "hotfix"),
			mode:           submitModeUrgent,
			capacity:       4,
			wantVoidFromID: 0,
		},
		{
			name:           "urgent capacity counts only remaining segments",
			target:         target,
			open:           open12,
			req:            urgentReq(head1, head3, "hotfix"),
			mode:           submitModeUrgent,
			capacity:       2,
			wantVoidFromID: seg2.ID,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, perr := decideSubmit(tc.target, tc.open, tc.sameBranch, tc.undecided, tc.req, tc.mode, tc.capacity)
			if tc.wantStatus == 0 {
				if perr != nil {
					t.Fatalf("decideSubmit() error = %+v, want no error", perr)
				}
				if tc.wantReplayID != 0 {
					if plan.Replay == nil || plan.Replay.ID != tc.wantReplayID {
						t.Fatalf("decideSubmit() replay = %+v, want segment %d", plan.Replay, tc.wantReplayID)
					}
				} else if plan.Replay != nil {
					t.Fatalf("decideSubmit() replay = %+v, want nil", plan.Replay)
				}
				if plan.VoidFromID != tc.wantVoidFromID {
					t.Errorf("decideSubmit() VoidFromID = %d, want %d", plan.VoidFromID, tc.wantVoidFromID)
				}
				return
			}
			if perr == nil {
				t.Fatalf("decideSubmit() succeeded with plan %+v, want %d %s", plan, tc.wantStatus, tc.wantCode)
			}
			if perr.Status != tc.wantStatus || perr.Type != problem.ProblemTypePrefix+tc.wantCode {
				t.Errorf("problem = %d %q (%+v), want %d %s", perr.Status, perr.Type, perr, tc.wantStatus, tc.wantCode)
			}
			if perr.Title != tc.wantTitle {
				t.Errorf("problem title = %q, want %q", perr.Title, tc.wantTitle)
			}
			if tc.wantUnknownID != 0 {
				want := urgentLandingUnknownProblem(tc.wantUnknownID)
				if perr.Detail != want.Detail || perr.Title != want.Title || !reflect.DeepEqual(perr.Ext, want.Ext) {
					t.Errorf("problem = %q %q %+v, want %q %q %+v", perr.Title, perr.Detail, perr.Ext, want.Title, want.Detail, want.Ext)
				}
				return
			}
			if perr.Detail != tc.wantDetail {
				t.Errorf("problem detail = %q, want %q", perr.Detail, tc.wantDetail)
			}
			if !reflect.DeepEqual(perr.Ext, tc.wantExt) {
				t.Errorf("problem extensions = %#v, want %#v", perr.Ext, tc.wantExt)
			}
		})
	}
}

func TestLoadSubmitFactsUsesTransactionAndReportsState(t *testing.T) {
	gh := newFakeGitHub()
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
	repo := svc.repoKey()
	base := strings.Repeat("1", 40)
	head1 := strings.Repeat("2", 40)
	head2 := strings.Repeat("3", 40)
	head3 := strings.Repeat("4", 40)

	createTarget := func(target, head string) {
		t.Helper()
		row := targetRow{
			Repo: repo, Target: target, TargetHead: head, NextBase: head, LastLandedHead: head,
			ObservedAt: supportTimePtr(supportTestTime), Updated: supportTestTime,
		}
		if err := svc.store.createTarget(db, row); err != nil {
			t.Fatalf("creating target %s: %v", target, err)
		}
	}
	createTarget("main", base)
	createTarget("other", base)

	insertSegment := func(row *segmentRow) {
		t.Helper()
		if err := svc.store.insertSegment(db, row); err != nil {
			t.Fatalf("inserting segment %s: %v", row.Branch, err)
		}
	}
	segA := segmentRow{
		Repo: repo, Target: "main", Branch: "train/main/a", Kind: "segment",
		Base: base, Head: head1, RequestedBy: "dev", State: "accepted", AcceptedAt: supportTestTime,
	}
	insertSegment(&segA)
	segB := segmentRow{
		Repo: repo, Target: "main", Branch: "train/main/b", Kind: "segment",
		Base: head1, Head: head2, RequestedBy: "dev", State: "accepted", AcceptedAt: supportTestTime,
	}
	insertSegment(&segB)
	segOther := segmentRow{
		Repo: repo, Target: "other", Branch: "train/main/shared", Kind: "segment",
		Base: base, Head: head3, RequestedBy: "dev", State: "accepted", AcceptedAt: supportTestTime,
	}
	insertSegment(&segOther)

	missing, err := svc.loadSubmitFacts(db, "absent", "train/absent/a")
	if err != nil {
		t.Fatalf("loadSubmitFacts() for absent target: %v", err)
	}
	if missing.Found || missing.SameBranch != nil || missing.Undecided != nil || len(missing.Open) != 0 {
		t.Errorf("facts for absent target = %+v, want empty not found", missing)
	}

	facts, err := svc.loadSubmitFacts(db, "main", "train/main/a")
	if err != nil {
		t.Fatalf("loadSubmitFacts() for main: %v", err)
	}
	if !facts.Found || facts.Target.Target != "main" || facts.Target.TargetHead != base {
		t.Errorf("facts target = %+v found=%v, want main at %s", facts.Target, facts.Found, base)
	}
	if len(facts.Open) != 2 || facts.Open[0].ID != segA.ID || facts.Open[1].ID != segB.ID {
		t.Errorf("facts open = %+v, want segments %d and %d in order", facts.Open, segA.ID, segB.ID)
	}
	if facts.SameBranch == nil || facts.SameBranch.ID != segA.ID {
		t.Errorf("facts same branch = %+v, want segment %d", facts.SameBranch, segA.ID)
	}
	if facts.Undecided != nil {
		t.Errorf("facts undecided = %+v, want nil without pending land action", facts.Undecided)
	}

	otherFacts, err := svc.loadSubmitFacts(db, "main", "train/main/shared")
	if err != nil {
		t.Fatalf("loadSubmitFacts() for cross-target branch: %v", err)
	}
	if otherFacts.SameBranch == nil || otherFacts.SameBranch.ID != segOther.ID || otherFacts.SameBranch.Target != "other" {
		t.Errorf("cross-target same branch = %+v, want segment %d in other target", otherFacts.SameBranch, segOther.ID)
	}

	invalidAt := supportTestTime
	if err := svc.store.updateTargetColumns(db, repo, "main", map[string]any{"invalid_at": invalidAt}); err != nil {
		t.Fatalf("invalidating main: %v", err)
	}
	invalidFacts, err := svc.loadSubmitFacts(db, "main", "train/main/a")
	if err != nil {
		t.Fatalf("loadSubmitFacts() for invalid target: %v", err)
	}
	if invalidFacts.Found {
		t.Errorf("facts found = true for invalid target, want false")
	}
	if err := svc.store.updateTargetColumns(db, repo, "main", map[string]any{"invalid_at": nil}); err != nil {
		t.Fatalf("clearing main invalid_at: %v", err)
	}

	segA.State = "passed"
	if err := svc.store.updateSegment(db, segA); err != nil {
		t.Fatalf("marking first segment passed: %v", err)
	}
	rawIntent, err := json.Marshal(actionIntent{
		Kind: actionKindLand, Target: "main", SegmentID: segA.ID,
		Branch: segA.Branch, Base: segA.Base, Head: segA.Head, SHA: segA.Head,
	})
	if err != nil {
		t.Fatalf("encoding land intent: %v", err)
	}
	if _, err := svc.store.insertAction(db, actionRow{
		Repo: repo, Target: "main", Kind: actionKindLand, Intent: string(rawIntent),
		Status: string(actionPending), Created: supportTestTime,
	}); err != nil {
		t.Fatalf("seeding pending land action: %v", err)
	}

	var readOnlyFacts submitFacts
	err = db.Transaction(func(tx *gorm.DB) error {
		var loadErr error
		readOnlyFacts, loadErr = svc.loadSubmitFacts(tx, "main", "train/main/a")
		return loadErr
	}, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("loadSubmitFacts() in read-only transaction: %v", err)
	}
	if readOnlyFacts.Undecided == nil || readOnlyFacts.Undecided.ID != segA.ID {
		t.Errorf("read-only facts undecided = %+v, want segment %d", readOnlyFacts.Undecided, segA.ID)
	}

	err = db.Transaction(func(tx *gorm.DB) error {
		row := targetRow{
			Repo: repo, Target: "tx-only", TargetHead: base, NextBase: base, LastLandedHead: base,
			ObservedAt: supportTimePtr(supportTestTime), Updated: supportTestTime,
		}
		if err := svc.store.createTarget(tx, row); err != nil {
			return err
		}
		passed := segmentRow{
			Repo: repo, Target: "tx-only", Branch: "train/tx-only/passed",
			Kind: "segment", Base: base, Head: base, State: "passed",
			RequestedBy: "dev", AcceptedAt: supportTestTime,
		}
		if err := svc.store.insertSegment(tx, &passed); err != nil {
			return err
		}
		open := segmentRow{
			Repo: repo, Target: "tx-only", Branch: "train/tx-only/open",
			Kind: "segment", Base: base, Head: base, State: "accepted",
			RequestedBy: "dev", AcceptedAt: supportTestTime,
		}
		if err := svc.store.insertSegment(tx, &open); err != nil {
			return err
		}
		txIntent, err := json.Marshal(actionIntent{
			Kind: actionKindLand, Target: "tx-only", SegmentID: passed.ID,
			Branch: passed.Branch, Base: passed.Base, Head: passed.Head, SHA: passed.Head,
		})
		if err != nil {
			return err
		}
		if _, err := svc.store.insertAction(tx, actionRow{
			Repo: repo, Target: "tx-only", Kind: actionKindLand, Intent: string(txIntent),
			Status: string(actionPending), Created: supportTestTime,
		}); err != nil {
			return err
		}
		txOnly, err := svc.loadSubmitFacts(tx, "tx-only", open.Branch)
		if err != nil {
			return err
		}
		if !txOnly.Found || txOnly.Target.Target != "tx-only" {
			t.Errorf("loadSubmitFacts() did not read target through the passed transaction: %+v", txOnly)
		}
		if len(txOnly.Open) != 2 || txOnly.Open[0].ID != passed.ID || txOnly.Open[1].ID != open.ID {
			t.Errorf("open segments through passed transaction = %+v, want [%d %d]", txOnly.Open, passed.ID, open.ID)
		}
		if txOnly.SameBranch == nil || txOnly.SameBranch.ID != open.ID {
			t.Errorf("same-branch segment through passed transaction = %+v, want segment %d", txOnly.SameBranch, open.ID)
		}
		if txOnly.Undecided == nil || txOnly.Undecided.ID != passed.ID {
			t.Errorf("undecided segment through passed transaction = %+v, want segment %d", txOnly.Undecided, passed.ID)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("loadSubmitFacts() with uncommitted transaction row: %v", err)
	}
}
