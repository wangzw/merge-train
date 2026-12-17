package train

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

type statusTestSource struct {
	resources    map[string]ResourceStatus
	resourcesFor func(target string) map[string]ResourceStatus
	segment      func(segmentRow) (segmentRuntimeInfo, error)
	target       func(targetRow) (targetRuntimeInfo, error)
}

func (s statusTestSource) Resources(target string) map[string]ResourceStatus {
	if s.resourcesFor != nil {
		return s.resourcesFor(target)
	}
	return s.resources
}

func (s statusTestSource) SegmentRuntime(_ *gorm.DB, seg segmentRow) (segmentRuntimeInfo, error) {
	if s.segment != nil {
		return s.segment(seg)
	}
	return segmentRuntimeInfo{}, nil
}

func (s statusTestSource) TargetRuntime(_ *gorm.DB, row targetRow) (targetRuntimeInfo, error) {
	if s.target != nil {
		return s.target(row)
	}
	return targetRuntimeInfo{}, nil
}

func statusTestIntPtr(v int) *int {
	return &v
}

func statusTestInt64Ptr(v int64) *int64 {
	return &v
}

func statusTestStringPtr(v string) *string {
	return &v
}

func statusTestSeedTarget(t *testing.T, env *actorTestEnv, mutate func(*targetRow)) targetRow {
	t.Helper()
	row := targetRow{
		Repo:           env.repo,
		Target:         env.cfg.DefaultTarget,
		TargetHead:     "target-head",
		NextBase:       "next-base",
		LastLandedHead: "target-head",
		Updated:        env.now,
	}
	if mutate != nil {
		mutate(&row)
	}
	if err := env.svc.store.createTarget(env.db, row); err != nil {
		t.Fatalf("seeding target %s: %v", row.Target, err)
	}
	return row
}

func statusTestSeedSegment(t *testing.T, env *actorTestEnv, branch string, mutate func(*segmentRow)) segmentRow {
	t.Helper()
	row := segmentRow{
		Repo:        env.repo,
		Target:      env.cfg.DefaultTarget,
		Branch:      branch,
		Kind:        "segment",
		Base:        "base",
		Head:        branch + "-head",
		Tag:         "tag-" + branch,
		RequestedBy: "tester",
		State:       "accepted",
		AcceptedAt:  env.now,
	}
	if mutate != nil {
		mutate(&row)
	}
	if err := env.svc.store.insertSegment(env.db, &row); err != nil {
		t.Fatalf("seeding segment %s: %v", branch, err)
	}
	return row
}

func statusTestDecodeJSON(t *testing.T, value any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encoding response: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decoding response %s: %v", raw, err)
	}
	return decoded
}

// TestStatusSnapshotShapeAndFields checks the complete status snapshot shape,
// segment ordering, ended-segment exclusion, and runtime-driven failure data.
func TestStatusSnapshotShapeAndFields(t *testing.T) {
	const (
		targetHead = "8da2e6120975e75b0934c9b8b9c9fb6efcbcfb2a"
		nextBase   = "c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0"
		head1      = "4b1d0e9c2a7f63e815d40c9b7a2e1f0d3c5b6a78"
		head2      = "f3a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7"
		head3      = "d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0"
	)
	observed := time.Date(2026, 12, 14, 8, 45, 0, 0, time.UTC)
	accepted1 := time.Date(2026, 12, 14, 8, 50, 0, 0, time.UTC)
	accepted2 := time.Date(2026, 12, 14, 8, 52, 0, 0, time.UTC)
	accepted3 := time.Date(2026, 12, 14, 8, 54, 0, 0, time.UTC)

	env := newActorTestEnv(t, nil)
	statusTestSeedTarget(t, env, func(row *targetRow) {
		row.TargetHead = targetHead
		row.NextBase = nextBase
		row.LastLandedHead = targetHead
		row.ObservedAt = supportTimePtr(observed)
		row.LastCursor = 1842
	})
	seg1 := statusTestSeedSegment(t, env, "train/main/20261214-093000", func(row *segmentRow) {
		row.Base = targetHead
		row.Head = head1
		row.State = "passed"
		row.CheckPR = statusTestIntPtr(101)
		row.Tag = "issue-61"
		row.RequestedBy = "engineer/session-a"
		row.AcceptedAt = accepted1
	})
	seg2 := statusTestSeedSegment(t, env, "train/main/20261214-093500", func(row *segmentRow) {
		row.Base = head1
		row.Head = head2
		row.State = "failed"
		row.CheckPR = statusTestIntPtr(102)
		row.Tag = "issue-66"
		row.RequestedBy = "engineer/session-b"
		row.AcceptedAt = accepted2
	})
	seg3 := statusTestSeedSegment(t, env, "train/main/20261214-093900", func(row *segmentRow) {
		row.Base = head2
		row.Head = head3
		row.State = "checking"
		row.Tag = "issue-70"
		row.RequestedBy = "engineer/session-c"
		row.AcceptedAt = accepted3
	})
	_ = statusTestSeedSegment(t, env, "train/main/20261214-090000", func(row *segmentRow) {
		row.State = "landed"
		row.Ended = supportTimePtr(time.Date(2026, 12, 14, 8, 40, 0, 0, time.UTC))
	})

	failure := &FailureEvidence{
		Checks: []FailureCheck{{
			Check:      "unit",
			AppID:      15368,
			Source:     "check_run",
			RunID:      statusTestInt64Ptr(902),
			Job:        statusTestStringPtr("unit"),
			Tests:      []string{"TestCacheEviction"},
			Conclusion: statusTestStringPtr("failure"),
			LogURL:     statusTestStringPtr("https://github.com/example/project/actions/runs/902"),
		}},
		DiffFiles:     []string{"internal/cache/eviction.go"},
		DiffFileCount: 1,
		Attempts:      1,
	}
	env.svc.statusSource = statusTestSource{
		segment: func(seg segmentRow) (segmentRuntimeInfo, error) {
			info := segmentRuntimeInfo{Failure: failure}
			if seg.ID == seg3.ID {
				info.WaitingForCheck = "2 required checks pending"
			}
			return info, nil
		},
	}

	resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if resp.Target != "main" || resp.TargetHead != targetHead || resp.NextBase != nextBase {
		t.Errorf("target fields = %q/%q/%q, want main/%q/%q", resp.Target, resp.TargetHead, resp.NextBase, targetHead, nextBase)
	}
	if !resp.ObservedAt.Equal(observed) || resp.Cursor != 1842 {
		t.Errorf("observed_at=%v cursor=%d, want %v/1842", resp.ObservedAt, resp.Cursor, observed)
	}
	if resp.Broken != nil {
		t.Errorf("broken = %+v, want nil", resp.Broken)
	}
	if resp.Paused.Paused {
		t.Errorf("paused = %+v, want false", resp.Paused)
	}
	if _, ok := resp.Resources["hosted"]; !ok {
		t.Errorf("resources = %+v, want hosted pool", resp.Resources)
	}
	if len(resp.Segments) != 3 {
		t.Fatalf("segments = %+v, want 3 open segments", resp.Segments)
	}
	wantIDs := []int64{seg1.ID, seg2.ID, seg3.ID}
	for i, wantID := range wantIDs {
		if resp.Segments[i].SegmentID != wantID {
			t.Errorf("segment %d id = %d, want %d", i, resp.Segments[i].SegmentID, wantID)
		}
	}

	first := resp.Segments[0]
	if first.Kind != "segment" || first.Branch != "train/main/20261214-093000" || first.Base != targetHead || first.Head != head1 {
		t.Errorf("first segment identity = %+v", first)
	}
	if first.State != "passed" || first.CheckPR == nil || *first.CheckPR != 101 || first.Tag != "issue-61" || first.RequestedBy != "engineer/session-a" {
		t.Errorf("first segment fields = %+v", first)
	}
	if !first.AcceptedAt.Equal(accepted1) || first.BlockedBy != "none" || first.BlockedDetail != nil || first.Failure != nil {
		t.Errorf("first segment status = %+v", first)
	}

	second := resp.Segments[1]
	if second.State != "failed" || second.CheckPR == nil || *second.CheckPR != 102 || second.Tag != "issue-66" || second.RequestedBy != "engineer/session-b" {
		t.Errorf("second segment fields = %+v", second)
	}
	if !second.AcceptedAt.Equal(accepted2) || second.BlockedBy != "failure_pending" || second.BlockedDetail != nil {
		t.Errorf("second segment block = %+v", second)
	}
	if !reflect.DeepEqual(second.Failure, failure) {
		t.Errorf("second segment failure = %+v, want %+v", second.Failure, failure)
	}

	third := resp.Segments[2]
	if third.State != "checking" || third.CheckPR != nil || third.Tag != "issue-70" || third.RequestedBy != "engineer/session-c" {
		t.Errorf("third segment fields = %+v", third)
	}
	if !third.AcceptedAt.Equal(accepted3) || third.BlockedBy != "waiting_for_check" || third.BlockedDetail == nil || *third.BlockedDetail != "2 required checks pending" {
		t.Errorf("third segment block = %+v", third)
	}
	if third.Failure != nil {
		t.Errorf("third segment failure = %+v, want nil for non-failed state", third.Failure)
	}

	doc := statusTestDecodeJSON(t, resp)
	if paused, ok := doc["paused"].(bool); !ok || paused {
		t.Errorf("paused JSON = %#v, want false", doc["paused"])
	}
	if broken, ok := doc["broken"]; !ok || broken != nil {
		t.Errorf("broken JSON = %#v, want null", doc["broken"])
	}
	if got := doc["observed_at"]; got != observed.Format(time.RFC3339) {
		t.Errorf("observed_at JSON = %#v, want %s", got, observed.Format(time.RFC3339))
	}
	if got := doc["cursor"]; got != float64(1842) {
		t.Errorf("cursor JSON = %#v, want 1842", got)
	}
	segmentsJSON, ok := doc["segments"].([]any)
	if !ok || len(segmentsJSON) != 3 {
		t.Fatalf("segments JSON = %#v, want three entries", doc["segments"])
	}
	firstJSON, ok := segmentsJSON[0].(map[string]any)
	if !ok {
		t.Fatalf("first segment JSON = %#v", segmentsJSON[0])
	}
	for _, key := range []string{"segment_id", "kind", "branch", "base", "head", "state", "check_pr", "tag", "requested_by", "accepted_at", "blocked_by", "blocked_detail", "failure"} {
		if _, ok := firstJSON[key]; !ok {
			t.Errorf("first segment JSON missing %q: %#v", key, firstJSON)
		}
	}
	if firstJSON["check_pr"] != float64(101) || firstJSON["blocked_detail"] != nil || firstJSON["failure"] != nil {
		t.Errorf("first segment JSON fields = %#v", firstJSON)
	}
	secondJSON := segmentsJSON[1].(map[string]any)
	if _, ok := secondJSON["failure"].(map[string]any); !ok {
		t.Errorf("second segment JSON failure = %#v, want object", secondJSON["failure"])
	}
}

// TestStatusRegistrationAndSnapshotOnly checks that new targets register
// through GitHub while valid targets read only the SQLite snapshot.
func TestStatusRegistrationAndSnapshotOnly(t *testing.T) {
	t.Run("new target registers through GitHub", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			gh.setBranch("integ/release-1", "head-rel")
		})
		ctx := context.Background()
		resp, err := env.svc.Status(ctx, StatusRequest{Target: "integ/release-1"})
		if err != nil {
			t.Fatalf("registering status: %v", err)
		}
		if resp.Target != "integ/release-1" || resp.TargetHead != "head-rel" || resp.NextBase != "head-rel" {
			t.Errorf("registered snapshot = %+v", resp)
		}
		if !resp.ObservedAt.Equal(env.now) || resp.Cursor != 0 {
			t.Errorf("observed_at=%v cursor=%d, want %v/0", resp.ObservedAt, resp.Cursor, env.now)
		}
		if resp.Segments == nil || len(resp.Segments) != 0 {
			t.Errorf("segments = %#v, want empty non-nil slice", resp.Segments)
		}
		if resp.Broken != nil || resp.Paused.Paused {
			t.Errorf("broken/paused = %+v/%+v, want nil/false", resp.Broken, resp.Paused)
		}
		if calls := env.gh.branchHeadCallCount("integ/release-1"); calls != 1 {
			t.Errorf("BranchHead calls = %d, want 1", calls)
		}
		row, found, err := env.svc.store.targetByKey(env.db, env.repo, "integ/release-1")
		if err != nil || !found {
			t.Fatalf("loading registered target: found=%v err=%v", found, err)
		}
		if row.TargetHead != "head-rel" || row.NextBase != "head-rel" || row.LastLandedHead != "head-rel" {
			t.Errorf("registered row baseline = %+v", row)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) || row.InvalidAt != nil {
			t.Errorf("registered row timestamps = %+v", row)
		}

		if _, err := env.svc.Status(ctx, StatusRequest{Target: "integ/release-1"}); err != nil {
			t.Fatalf("second status: %v", err)
		}
		if calls := env.gh.branchHeadCallCount("integ/release-1"); calls != 1 {
			t.Errorf("BranchHead calls after valid snapshot = %d, want 1", calls)
		}
	})

	t.Run("existing valid target does not call GitHub", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		observed := env.now.Add(-time.Hour)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.TargetHead = "seed-head"
			row.NextBase = "seed-next"
			row.LastLandedHead = "seed-head"
			row.ObservedAt = supportTimePtr(observed)
		})
		ctx := context.Background()
		resp, err := env.svc.Status(ctx, StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status of existing target: %v", err)
		}
		if resp.TargetHead != "seed-head" || resp.NextBase != "seed-next" || !resp.ObservedAt.Equal(observed) {
			t.Errorf("existing snapshot = %+v", resp)
		}
		if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
			t.Errorf("BranchHead calls for existing valid target = %d, want 0", calls)
		}
		if _, err := env.svc.Status(ctx, StatusRequest{Target: "main"}); err != nil {
			t.Fatalf("second status: %v", err)
		}
		if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
			t.Errorf("BranchHead calls after second snapshot = %d, want 0", calls)
		}
	})

	t.Run("missing new target returns not-found", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		_, err := env.svc.Status(context.Background(), StatusRequest{Target: "integ/missing"})
		if err == nil {
			t.Fatal("status of missing target succeeded")
		}
		code, status, _ := problemCode(t, err)
		if code != "urn:merge-train:not-found" || status != 404 {
			t.Errorf("missing target problem = %s/%d, want not-found/404", code, status)
		}
		if calls := env.gh.branchHeadCallCount("integ/missing"); calls != 1 {
			t.Errorf("BranchHead calls = %d, want 1", calls)
		}
		if _, found, err := env.svc.store.targetByKey(env.db, env.repo, "integ/missing"); err != nil || found {
			t.Errorf("missing target record exists: found=%v err=%v", found, err)
		}
	})
}

// TestStatusInvalidTargetNotFoundAndRecovery checks that an invalidated target
// returns not-found and is rebuilt once its branch reappears.
func TestStatusInvalidTargetNotFoundAndRecovery(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-a")
	})
	env.start(t)
	ctx := context.Background()

	first, err := env.svc.Status(ctx, StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("initial status: %v", err)
	}
	if first.TargetHead != "head-a" || first.NextBase != "head-a" || !first.ObservedAt.Equal(env.now) {
		t.Errorf("initial snapshot = %+v", first)
	}
	if calls := env.gh.branchHeadCallCount("main"); calls != 1 {
		t.Errorf("BranchHead calls after initial registration = %d, want 1", calls)
	}

	env.gh.removeBranch("main")
	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("tick on missing target: %v", err)
	}
	invalidRow, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading invalid target: found=%v err=%v", found, err)
	}
	if invalidRow.InvalidAt == nil || !invalidRow.InvalidAt.Equal(env.now) {
		t.Fatalf("invalid_at = %v, want %v", invalidRow.InvalidAt, env.now)
	}

	_, err = env.svc.Status(ctx, StatusRequest{Target: "main"})
	if err == nil {
		t.Fatal("status of invalid target succeeded")
	}
	code, status, _ := problemCode(t, err)
	if code != "urn:merge-train:not-found" || status != 404 {
		t.Errorf("invalid target problem = %s/%d, want not-found/404", code, status)
	}
	stillInvalid, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found || stillInvalid.InvalidAt == nil {
		t.Errorf("invalid target changed after not-found: found=%v err=%v row=%+v", found, err, stillInvalid)
	}

	env.clk.Advance(5 * time.Second)
	recoveredAt := env.clk.Now()
	env.gh.setBranch("main", "head-b")
	recovered, err := env.svc.Status(ctx, StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("recovering status: %v", err)
	}
	if recovered.TargetHead != "head-b" || recovered.NextBase != "head-b" || !recovered.ObservedAt.Equal(recoveredAt) {
		t.Errorf("recovered snapshot = %+v, want head-b at %v", recovered, recoveredAt)
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading recovered target: found=%v err=%v", found, err)
	}
	if row.InvalidAt != nil || row.TargetHead != "head-b" || row.LastLandedHead != "head-b" || row.NextBase != "head-b" {
		t.Errorf("recovered row = %+v", row)
	}
	if row.ObservedAt == nil || !row.ObservedAt.Equal(recoveredAt) {
		t.Errorf("recovered observed_at = %v, want %v", row.ObservedAt, recoveredAt)
	}
	if recovered.Cursor != row.LastCursor {
		t.Errorf("cursor = %d, want last_cursor %d", recovered.Cursor, row.LastCursor)
	}
	callsAfterRecovery := env.gh.branchHeadCallCount("main")
	if _, err := env.svc.Status(ctx, StatusRequest{Target: "main"}); err != nil {
		t.Fatalf("status after recovery: %v", err)
	}
	if calls := env.gh.branchHeadCallCount("main"); calls != callsAfterRecovery {
		t.Errorf("BranchHead calls after recovered snapshot = %d, want %d", calls, callsAfterRecovery)
	}
}

// TestStatusPausedAndBrokenShapes checks the paused and broken JSON shapes and
// the generated block details for paused and broken targets.
func TestStatusPausedAndBrokenShapes(t *testing.T) {
	t.Run("paused object and false shape", func(t *testing.T) {
		pausedAt := time.Date(2026, 12, 14, 8, 50, 0, 0, time.UTC)
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.Paused = true
			row.PausedSince = supportTimePtr(pausedAt)
			row.PausedReason = "GitHub incident"
			row.ObservedAt = supportTimePtr(time.Date(2026, 12, 14, 8, 55, 0, 0, time.UTC))
		})
		statusTestSeedSegment(t, env, "train/main/seg-paused", nil)

		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if !resp.Paused.Paused || !resp.Paused.Since.Equal(pausedAt) || resp.Paused.Reason != "GitHub incident" {
			t.Errorf("paused = %+v, want since %v reason GitHub incident", resp.Paused, pausedAt)
		}
		if resp.Broken != nil {
			t.Errorf("broken = %+v, want nil", resp.Broken)
		}
		if len(resp.Segments) != 1 {
			t.Fatalf("segments = %+v, want one", resp.Segments)
		}
		seg := resp.Segments[0]
		if seg.BlockedBy != "paused" || seg.BlockedDetail == nil || *seg.BlockedDetail != "paused since 2026-12-14T08:50:00Z: GitHub incident" {
			t.Errorf("paused segment block = %s/%v", seg.BlockedBy, seg.BlockedDetail)
		}
		doc := statusTestDecodeJSON(t, resp)
		paused, ok := doc["paused"].(map[string]any)
		if !ok {
			t.Fatalf("paused JSON = %#v, want object", doc["paused"])
		}
		if paused["since"] != "2026-12-14T08:50:00Z" || paused["reason"] != "GitHub incident" {
			t.Errorf("paused JSON fields = %#v", paused)
		}
		if broken, ok := doc["broken"]; !ok || broken != nil {
			t.Errorf("broken JSON = %#v, want null", doc["broken"])
		}
	})

	t.Run("healthy target marshals paused false and broken null", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Paused.Paused || resp.Broken != nil {
			t.Errorf("paused/broken = %+v/%+v, want false/nil", resp.Paused, resp.Broken)
		}
		doc := statusTestDecodeJSON(t, resp)
		if paused, ok := doc["paused"].(bool); !ok || paused {
			t.Errorf("paused JSON = %#v, want false", doc["paused"])
		}
		if broken, ok := doc["broken"]; !ok || broken != nil {
			t.Errorf("broken JSON = %#v, want null", doc["broken"])
		}
	})

	t.Run("broken object with generated detail", func(t *testing.T) {
		brokenAt := time.Date(2026, 12, 14, 8, 40, 0, 0, time.UTC)
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.BrokenAt = supportTimePtr(brokenAt)
			row.BrokenHead = "bad-head"
			row.BrokenDetail = "unit failed"
			row.BrokenLastPassed = "good-head"
			row.ObservedAt = supportTimePtr(time.Date(2026, 12, 14, 8, 45, 0, 0, time.UTC))
		})
		statusTestSeedSegment(t, env, "train/main/seg-normal", func(row *segmentRow) {
			row.Kind = "segment"
			row.State = "accepted"
		})
		statusTestSeedSegment(t, env, "train/main/urgent-fix", func(row *segmentRow) {
			row.Kind = "urgent"
			row.State = "accepted"
		})
		failing := []FailureCheck{
			{Check: "unit", AppID: 15368, Source: "check_run"},
			{Check: "lint", Source: "check_run"},
		}
		env.svc.statusSource = statusTestSource{
			target: func(targetRow) (targetRuntimeInfo, error) {
				return targetRuntimeInfo{Failing: failing}, nil
			},
		}

		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Broken == nil {
			t.Fatal("broken = nil, want breakage object")
		}
		if !resp.Broken.Since.Equal(brokenAt) || resp.Broken.LastPassed != "good-head" {
			t.Errorf("broken fields = %+v", resp.Broken)
		}
		if !reflect.DeepEqual(resp.Broken.Failing, failing) {
			t.Errorf("broken failing = %+v, want %+v", resp.Broken.Failing, failing)
		}
		if len(resp.Segments) != 2 {
			t.Fatalf("segments = %+v, want two", resp.Segments)
		}
		normal := resp.Segments[0]
		if normal.BlockedBy != "breakage" || normal.BlockedDetail == nil || *normal.BlockedDetail != "broken since 2026-12-14T08:40:00Z: failing unit, lint" {
			t.Errorf("normal segment block = %s/%v", normal.BlockedBy, normal.BlockedDetail)
		}
		urgent := resp.Segments[1]
		if urgent.BlockedBy != "none" || urgent.BlockedDetail != nil {
			t.Errorf("urgent segment block = %s/%v, want none/null", urgent.BlockedBy, urgent.BlockedDetail)
		}
		doc := statusTestDecodeJSON(t, resp)
		broken, ok := doc["broken"].(map[string]any)
		if !ok {
			t.Fatalf("broken JSON = %#v, want object", doc["broken"])
		}
		if broken["since"] != "2026-12-14T08:40:00Z" || broken["last_passed"] != "good-head" {
			t.Errorf("broken JSON fields = %#v", broken)
		}
		if failingJSON, ok := broken["failing"].([]any); !ok || len(failingJSON) != 2 {
			t.Errorf("broken JSON failing = %#v, want two entries", broken["failing"])
		}
		if paused, ok := doc["paused"].(bool); !ok || paused {
			t.Errorf("paused JSON = %#v, want false", doc["paused"])
		}
	})

	t.Run("breakage detail from status source", func(t *testing.T) {
		brokenAt := time.Date(2026, 12, 14, 8, 40, 0, 0, time.UTC)
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.BrokenAt = supportTimePtr(brokenAt)
			row.BrokenLastPassed = "good-head"
		})
		statusTestSeedSegment(t, env, "train/main/seg-normal", func(row *segmentRow) {
			row.State = "accepted"
		})
		env.svc.statusSource = statusTestSource{
			target: func(targetRow) (targetRuntimeInfo, error) {
				return targetRuntimeInfo{BreakageDetail: "protected branch rule main rejected the update"}, nil
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Broken == nil || resp.Broken.Failing == nil || len(resp.Broken.Failing) != 0 {
			t.Errorf("broken = %+v, want empty non-nil failing list", resp.Broken)
		}
		seg := resp.Segments[0]
		if seg.BlockedBy != "breakage" || seg.BlockedDetail == nil || *seg.BlockedDetail != "protected branch rule main rejected the update" {
			t.Errorf("breakage block = %s/%v", seg.BlockedBy, seg.BlockedDetail)
		}
	})

	t.Run("healthy target ignores runtime failing checks", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		statusTestSeedSegment(t, env, "train/main/seg-normal", nil)
		env.svc.statusSource = statusTestSource{
			target: func(targetRow) (targetRuntimeInfo, error) {
				return targetRuntimeInfo{Failing: []FailureCheck{{Check: "unit"}}, BreakageDetail: "should not appear"}, nil
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Broken != nil {
			t.Errorf("broken = %+v, want nil", resp.Broken)
		}
		if resp.Segments[0].BlockedBy != "none" || resp.Segments[0].BlockedDetail != nil {
			t.Errorf("segment block = %s/%v, want none/null", resp.Segments[0].BlockedBy, resp.Segments[0].BlockedDetail)
		}
	})
}

// TestStatusResourcesDefault checks the default resource pools for hosted and
// self-hosted capacity, including the unlimited hosted available value.
func TestStatusResourcesDefault(t *testing.T) {
	t.Run("unlimited hosted without self-hosted labels", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.MaxConcurrentJobs = nil
			cfg.SelfHostedLabels = nil
		})
		statusTestSeedTarget(t, env, nil)
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		resources := resp.Resources
		if len(resources) != 1 {
			t.Fatalf("resources = %+v, want only hosted", resources)
		}
		hosted, ok := resources["hosted"]
		if !ok {
			t.Fatalf("resources = %+v, want hosted key", resources)
		}
		if hosted.MaxConcurrentJobs != nil || hosted.Online != nil || hosted.Busy != nil {
			t.Errorf("hosted optional fields = %+v, want nil", hosted)
		}
		if hosted.InProgress == nil || *hosted.InProgress != 0 || hosted.Pending != 0 {
			t.Errorf("hosted occupancy = %+v, want in_progress 0 pending 0", hosted)
		}
		if hosted.Available != nil {
			t.Errorf("hosted available = %v, want nil", *hosted.Available)
		}
		direct := defaultStatusSource{cfg: env.svc.cfg}.Resources("main")
		if !reflect.DeepEqual(resources, direct) {
			t.Errorf("status resources = %+v, want default %+v", resources, direct)
		}
		doc := statusTestDecodeJSON(t, resp)
		resourcesJSON := doc["resources"].(map[string]any)
		hostedJSON := resourcesJSON["hosted"].(map[string]any)
		if available, ok := hostedJSON["available"]; !ok || available != nil {
			t.Errorf("hosted available JSON = %#v, want null", hostedJSON["available"])
		}
		if maxJobs, ok := hostedJSON["max_concurrent_jobs"]; !ok || maxJobs != nil {
			t.Errorf("hosted max_concurrent_jobs JSON = %#v, want null", hostedJSON["max_concurrent_jobs"])
		}
		if hostedJSON["in_progress"] != float64(0) || hostedJSON["pending"] != float64(0) {
			t.Errorf("hosted JSON = %#v", hostedJSON)
		}
		if _, ok := hostedJSON["online"]; ok {
			t.Errorf("hosted JSON has online: %#v", hostedJSON)
		}
		if _, ok := hostedJSON["busy"]; ok {
			t.Errorf("hosted JSON has busy: %#v", hostedJSON)
		}
	})

	t.Run("configured hosted limit and self-hosted labels", func(t *testing.T) {
		limit := 20
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.MaxConcurrentJobs = &limit
			cfg.SelfHostedLabels = []string{"self-hosted-linux", "gpu"}
		})
		statusTestSeedTarget(t, env, nil)
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		resources := resp.Resources
		if len(resources) != 3 {
			t.Fatalf("resources = %+v, want hosted and two self-hosted pools", resources)
		}
		hosted, ok := resources["hosted"]
		if !ok {
			t.Fatalf("resources = %+v, want hosted key", resources)
		}
		if hosted.MaxConcurrentJobs == nil || *hosted.MaxConcurrentJobs != 20 {
			t.Errorf("hosted max = %v, want 20", hosted.MaxConcurrentJobs)
		}
		if hosted.InProgress == nil || *hosted.InProgress != 0 || hosted.Pending != 0 {
			t.Errorf("hosted occupancy = %+v", hosted)
		}
		if hosted.Available == nil || *hosted.Available != 20 {
			t.Errorf("hosted available = %v, want 20", hosted.Available)
		}
		for _, label := range []string{"self-hosted-linux", "gpu"} {
			pool, ok := resources[label]
			if !ok {
				t.Errorf("resources missing label %q: %+v", label, resources)
				continue
			}
			if pool.Online == nil || *pool.Online != 0 || pool.Busy == nil || *pool.Busy != 0 {
				t.Errorf("%s online/busy = %+v, want 0/0", label, pool)
			}
			if pool.Pending != 0 || pool.Available == nil || *pool.Available != 0 {
				t.Errorf("%s pending/available = %+v, want 0/0", label, pool)
			}
			if pool.MaxConcurrentJobs != nil || pool.InProgress != nil {
				t.Errorf("%s hosted fields present: %+v", label, pool)
			}
		}
		doc := statusTestDecodeJSON(t, resp)
		resourcesJSON, ok := doc["resources"].(map[string]any)
		if !ok {
			t.Fatalf("resources JSON = %#v, want object", doc["resources"])
		}
		hostedJSON, ok := resourcesJSON["hosted"].(map[string]any)
		if !ok {
			t.Fatalf("hosted JSON = %#v, want object", resourcesJSON["hosted"])
		}
		if hostedJSON["max_concurrent_jobs"] != float64(20) {
			t.Errorf("hosted max_concurrent_jobs JSON = %#v, want 20", hostedJSON["max_concurrent_jobs"])
		}
		for _, label := range []string{"self-hosted-linux", "gpu"} {
			poolJSON, ok := resourcesJSON[label].(map[string]any)
			if !ok {
				t.Errorf("%s JSON = %#v, want object", label, resourcesJSON[label])
				continue
			}
			if _, ok := poolJSON["max_concurrent_jobs"]; ok {
				t.Errorf("%s JSON has max_concurrent_jobs: %#v", label, poolJSON)
			}
			if _, ok := poolJSON["in_progress"]; ok {
				t.Errorf("%s JSON has in_progress: %#v", label, poolJSON)
			}
			if poolJSON["online"] != float64(0) || poolJSON["busy"] != float64(0) || poolJSON["pending"] != float64(0) || poolJSON["available"] != float64(0) {
				t.Errorf("%s JSON = %#v, want zero self-hosted values", label, poolJSON)
			}
		}
	})
}

// TestStatusCursorFromLastCursor checks that status returns targets.last_cursor
// both from seeded rows and after events advance it.
func TestStatusCursorFromLastCursor(t *testing.T) {
	t.Run("seeded last cursor", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.LastCursor = 1842
			row.ObservedAt = supportTimePtr(env.now)
		})
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Cursor != 1842 {
			t.Errorf("cursor = %d, want 1842", resp.Cursor)
		}
		if row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main"); err != nil || !found || row.LastCursor != 1842 {
			t.Errorf("last_cursor row = found %v err %v value %d, want 1842", found, err, row.LastCursor)
		}
	})

	t.Run("cursor follows appended events", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.ObservedAt = supportTimePtr(env.now)
		})
		_, cursor, err := env.svc.store.appendEvents(env.db, env.repo, "main", []EventDraft{
			{
				Type: "target_paused",
				At:   env.now,
				Payload: TargetPausedPayload{
					Target:        "main",
					SchemaVersion: 1,
					Since:         env.now,
					Reason:        "maintenance",
					RequestedBy:   "operator",
				},
			},
			{
				Type: "target_resumed",
				At:   env.now.Add(time.Second),
				Payload: TargetResumedPayload{
					Target:        "main",
					SchemaVersion: 1,
					Since:         env.now,
					Reason:        "done",
					RequestedBy:   "operator",
				},
			},
		})
		if err != nil {
			t.Fatalf("appending events: %v", err)
		}
		if cursor != 2 {
			t.Fatalf("appended cursor = %d, want 2", cursor)
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Cursor != cursor || resp.Cursor != 2 {
			t.Errorf("cursor = %d, want %d", resp.Cursor, cursor)
		}
	})
}

// TestBlockedByAllValuesAndPriority checks each blocked_by value, its detail
// rules, and the full priority order through injected runtime information.
func TestBlockedByAllValuesAndPriority(t *testing.T) {
	t.Run("failure_pending has highest priority", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.BrokenAt = supportTimePtr(supportTestTime.Add(-time.Hour))
			row.BrokenLastPassed = "good-head"
			row.Paused = true
			row.PausedSince = supportTimePtr(supportTestTime.Add(-time.Hour))
			row.PausedReason = "maintenance"
		})
		statusTestSeedSegment(t, env, "train/main/failed", func(row *segmentRow) {
			row.State = "failed"
			row.Kind = "segment"
			row.CheckPR = statusTestIntPtr(102)
		})
		failure := &FailureEvidence{
			Checks:        []FailureCheck{{Check: "unit", Source: "check_run"}},
			DiffFiles:     []string{"internal/cache/eviction.go"},
			DiffFileCount: 1,
			Attempts:      1,
		}
		env.svc.statusSource = statusTestSource{
			segment: func(segmentRow) (segmentRuntimeInfo, error) {
				return segmentRuntimeInfo{
					Failure:               failure,
					WaitingForCheck:       "1 required check pending",
					ResourceBlocked:       true,
					ResourceBlockedDetail: "pool=hosted demand=1 available=0",
					BranchProtectedDetail: "required status checks",
				}, nil
			},
			target: func(targetRow) (targetRuntimeInfo, error) {
				return targetRuntimeInfo{
					Failing:        []FailureCheck{{Check: "unit", Source: "check_run"}},
					BreakageDetail: "broken detail",
				}, nil
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		seg := resp.Segments[0]
		if seg.BlockedBy != "failure_pending" || seg.BlockedDetail != nil {
			t.Errorf("block = %s/%v, want failure_pending/null", seg.BlockedBy, seg.BlockedDetail)
		}
		if !reflect.DeepEqual(seg.Failure, failure) {
			t.Errorf("failure = %+v, want %+v", seg.Failure, failure)
		}
	})

	t.Run("branch_protected beats paused and predecessor", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.Paused = true
			row.PausedSince = supportTimePtr(time.Date(2026, 12, 14, 8, 50, 0, 0, time.UTC))
			row.PausedReason = "GitHub incident"
		})
		seg1 := statusTestSeedSegment(t, env, "train/main/seg-1", func(row *segmentRow) {
			row.State = "accepted"
		})
		statusTestSeedSegment(t, env, "train/main/seg-2", func(row *segmentRow) {
			row.State = "passed"
			row.Base = seg1.Head
		})
		env.svc.statusSource = statusTestSource{
			segment: func(seg segmentRow) (segmentRuntimeInfo, error) {
				if seg.State == "passed" {
					return segmentRuntimeInfo{BranchProtectedDetail: "required status checks must pass"}, nil
				}
				return segmentRuntimeInfo{BranchProtectedDetail: "ignored for accepted"}, nil
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Segments[0].BlockedBy != "paused" || resp.Segments[0].BlockedDetail == nil || *resp.Segments[0].BlockedDetail != "paused since 2026-12-14T08:50:00Z: GitHub incident" {
			t.Errorf("accepted segment block = %s/%v, want paused", resp.Segments[0].BlockedBy, resp.Segments[0].BlockedDetail)
		}
		second := resp.Segments[1]
		if second.BlockedBy != "branch_protected" || second.BlockedDetail == nil || *second.BlockedDetail != "required status checks must pass" {
			t.Errorf("passed segment block = %s/%v, want branch_protected detail", second.BlockedBy, second.BlockedDetail)
		}
	})

	t.Run("breakage beats paused and resources for accepted segments", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.BrokenAt = supportTimePtr(time.Date(2026, 12, 14, 8, 40, 0, 0, time.UTC))
			row.BrokenLastPassed = "good-head"
			row.Paused = true
			row.PausedSince = supportTimePtr(time.Date(2026, 12, 14, 8, 50, 0, 0, time.UTC))
			row.PausedReason = "GitHub incident"
		})
		statusTestSeedSegment(t, env, "train/main/seg-normal", func(row *segmentRow) {
			row.Kind = "segment"
			row.State = "accepted"
		})
		statusTestSeedSegment(t, env, "train/main/seg-urgent", func(row *segmentRow) {
			row.Kind = "urgent"
			row.State = "accepted"
		})
		env.svc.statusSource = statusTestSource{
			segment: func(segmentRow) (segmentRuntimeInfo, error) {
				return segmentRuntimeInfo{
					ResourceBlocked:       true,
					ResourceBlockedDetail: "pool=hosted demand=1 available=0",
				}, nil
			},
			target: func(targetRow) (targetRuntimeInfo, error) {
				return targetRuntimeInfo{BreakageDetail: "target head failed: unit"}, nil
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		normal := resp.Segments[0]
		if normal.BlockedBy != "breakage" || normal.BlockedDetail == nil || *normal.BlockedDetail != "target head failed: unit" {
			t.Errorf("normal segment block = %s/%v, want breakage", normal.BlockedBy, normal.BlockedDetail)
		}
		urgent := resp.Segments[1]
		if urgent.BlockedBy != "paused" || urgent.BlockedDetail == nil || *urgent.BlockedDetail != "paused since 2026-12-14T08:50:00Z: GitHub incident" {
			t.Errorf("urgent segment block = %s/%v, want paused (not breakage)", urgent.BlockedBy, urgent.BlockedDetail)
		}
	})

	t.Run("breakage skips urgent segments without pause", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.BrokenAt = supportTimePtr(time.Date(2026, 12, 14, 8, 40, 0, 0, time.UTC))
			row.BrokenLastPassed = "good-head"
		})
		blocked := statusTestSeedSegment(t, env, "train/main/urgent-blocked", func(row *segmentRow) {
			row.Kind = "urgent"
			row.State = "accepted"
		})
		statusTestSeedSegment(t, env, "train/main/urgent-free", func(row *segmentRow) {
			row.Kind = "urgent"
			row.State = "accepted"
		})
		env.svc.statusSource = statusTestSource{
			segment: func(seg segmentRow) (segmentRuntimeInfo, error) {
				if seg.ID == blocked.ID {
					return segmentRuntimeInfo{ResourceBlocked: true, ResourceBlockedDetail: "pool=self-hosted-linux demand=1 available=0"}, nil
				}
				return segmentRuntimeInfo{}, nil
			},
			target: func(targetRow) (targetRuntimeInfo, error) {
				return targetRuntimeInfo{BreakageDetail: "must not apply to urgent"}, nil
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Segments[0].BlockedBy != "resources" || resp.Segments[0].BlockedDetail == nil || *resp.Segments[0].BlockedDetail != "pool=self-hosted-linux demand=1 available=0" {
			t.Errorf("blocked urgent segment block = %s/%v, want resources", resp.Segments[0].BlockedBy, resp.Segments[0].BlockedDetail)
		}
		if resp.Segments[1].BlockedBy != "none" || resp.Segments[1].BlockedDetail != nil {
			t.Errorf("free urgent segment block = %s/%v, want none/null", resp.Segments[1].BlockedBy, resp.Segments[1].BlockedDetail)
		}
	})

	t.Run("paused beats resources predecessor waiting and not failed", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, func(row *targetRow) {
			row.Paused = true
			row.PausedSince = supportTimePtr(time.Date(2026, 12, 14, 8, 55, 0, 0, time.UTC))
			row.PausedReason = "GitHub incident"
		})
		statusTestSeedSegment(t, env, "train/main/accepted", func(row *segmentRow) {
			row.State = "accepted"
		})
		statusTestSeedSegment(t, env, "train/main/checking", func(row *segmentRow) {
			row.State = "checking"
		})
		statusTestSeedSegment(t, env, "train/main/passed", func(row *segmentRow) {
			row.State = "passed"
		})
		statusTestSeedSegment(t, env, "train/main/failed", func(row *segmentRow) {
			row.State = "failed"
		})
		env.svc.statusSource = statusTestSource{
			segment: func(segmentRow) (segmentRuntimeInfo, error) {
				return segmentRuntimeInfo{
					WaitingForCheck:       "1 required check pending",
					ResourceBlocked:       true,
					ResourceBlockedDetail: "pool=hosted demand=1 available=0",
				}, nil
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		const wantPaused = "paused since 2026-12-14T08:55:00Z: GitHub incident"
		for i := 0; i < 3; i++ {
			seg := resp.Segments[i]
			if seg.BlockedBy != "paused" || seg.BlockedDetail == nil || *seg.BlockedDetail != wantPaused {
				t.Errorf("segment %d block = %s/%v, want paused/%s", i, seg.BlockedBy, seg.BlockedDetail, wantPaused)
			}
		}
		failed := resp.Segments[3]
		if failed.BlockedBy != "failure_pending" || failed.BlockedDetail != nil {
			t.Errorf("failed segment block = %s/%v, want failure_pending/null", failed.BlockedBy, failed.BlockedDetail)
		}
	})

	t.Run("resources condition and detail", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		blocked := statusTestSeedSegment(t, env, "train/main/blocked", func(row *segmentRow) {
			row.State = "accepted"
		})
		statusTestSeedSegment(t, env, "train/main/free", func(row *segmentRow) {
			row.State = "accepted"
		})
		checking := statusTestSeedSegment(t, env, "train/main/checking", func(row *segmentRow) {
			row.State = "checking"
		})
		fallback := statusTestSeedSegment(t, env, "train/main/fallback", func(row *segmentRow) {
			row.State = "accepted"
		})
		env.svc.statusSource = statusTestSource{
			segment: func(seg segmentRow) (segmentRuntimeInfo, error) {
				switch seg.ID {
				case blocked.ID:
					return segmentRuntimeInfo{ResourceBlocked: true, ResourceBlockedDetail: "pool=hosted demand=2 available=1"}, nil
				case fallback.ID:
					return segmentRuntimeInfo{ResourceBlocked: true}, nil
				case checking.ID:
					return segmentRuntimeInfo{ResourceBlocked: true, ResourceBlockedDetail: "ignored", WaitingForCheck: "unit pending"}, nil
				default:
					return segmentRuntimeInfo{}, nil
				}
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Segments[0].BlockedBy != "resources" || resp.Segments[0].BlockedDetail == nil || *resp.Segments[0].BlockedDetail != "pool=hosted demand=2 available=1" {
			t.Errorf("blocked segment block = %s/%v, want resources detail", resp.Segments[0].BlockedBy, resp.Segments[0].BlockedDetail)
		}
		if resp.Segments[1].BlockedBy != "none" || resp.Segments[1].BlockedDetail != nil {
			t.Errorf("free accepted segment block = %s/%v, want none/null", resp.Segments[1].BlockedBy, resp.Segments[1].BlockedDetail)
		}
		if resp.Segments[2].BlockedBy != "waiting_for_check" || resp.Segments[2].BlockedDetail == nil || *resp.Segments[2].BlockedDetail != "unit pending" {
			t.Errorf("checking segment block = %s/%v, want waiting_for_check", resp.Segments[2].BlockedBy, resp.Segments[2].BlockedDetail)
		}
		if resp.Segments[3].BlockedBy != "resources" || resp.Segments[3].BlockedDetail == nil || *resp.Segments[3].BlockedDetail != "resources unavailable" {
			t.Errorf("fallback resource segment block = %s/%v, want resources fallback", resp.Segments[3].BlockedBy, resp.Segments[3].BlockedDetail)
		}
	})

	t.Run("predecessor_not_landed references prior segment", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		seg1 := statusTestSeedSegment(t, env, "train/main/seg-1", func(row *segmentRow) {
			row.State = "accepted"
		})
		seg2 := statusTestSeedSegment(t, env, "train/main/seg-2", func(row *segmentRow) {
			row.State = "passed"
			row.Base = seg1.Head
		})
		statusTestSeedSegment(t, env, "train/main/seg-3", func(row *segmentRow) {
			row.State = "passed"
			row.Base = seg2.Head
		})
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Segments[1].BlockedBy != "predecessor_not_landed" || resp.Segments[1].BlockedDetail == nil || *resp.Segments[1].BlockedDetail != strconv.FormatInt(seg1.ID, 10) {
			t.Errorf("second segment block = %s/%v, want predecessor %d", resp.Segments[1].BlockedBy, resp.Segments[1].BlockedDetail, seg1.ID)
		}
		if resp.Segments[2].BlockedBy != "predecessor_not_landed" || resp.Segments[2].BlockedDetail == nil || *resp.Segments[2].BlockedDetail != strconv.FormatInt(seg2.ID, 10) {
			t.Errorf("third segment block = %s/%v, want predecessor %d", resp.Segments[2].BlockedBy, resp.Segments[2].BlockedDetail, seg2.ID)
		}
	})

	t.Run("waiting_for_check and none", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		detailSeg := statusTestSeedSegment(t, env, "train/main/waiting-detail", func(row *segmentRow) {
			row.State = "checking"
		})
		statusTestSeedSegment(t, env, "train/main/waiting-fallback", func(row *segmentRow) {
			row.State = "checking"
		})
		statusTestSeedSegment(t, env, "train/main/accepted", func(row *segmentRow) {
			row.State = "accepted"
		})
		env.svc.statusSource = statusTestSource{
			segment: func(seg segmentRow) (segmentRuntimeInfo, error) {
				if seg.ID == detailSeg.ID {
					return segmentRuntimeInfo{WaitingForCheck: "2 required checks pending"}, nil
				}
				return segmentRuntimeInfo{}, nil
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if resp.Segments[0].BlockedBy != "waiting_for_check" || resp.Segments[0].BlockedDetail == nil || *resp.Segments[0].BlockedDetail != "2 required checks pending" {
			t.Errorf("detailed checking segment block = %s/%v", resp.Segments[0].BlockedBy, resp.Segments[0].BlockedDetail)
		}
		if resp.Segments[1].BlockedBy != "waiting_for_check" || resp.Segments[1].BlockedDetail == nil || *resp.Segments[1].BlockedDetail != "required checks pending" {
			t.Errorf("fallback checking segment block = %s/%v", resp.Segments[1].BlockedBy, resp.Segments[1].BlockedDetail)
		}
		if resp.Segments[2].BlockedBy != "none" || resp.Segments[2].BlockedDetail != nil {
			t.Errorf("accepted segment block = %s/%v, want none/null", resp.Segments[2].BlockedBy, resp.Segments[2].BlockedDetail)
		}

		firstEnv := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, firstEnv, nil)
		statusTestSeedSegment(t, firstEnv, "train/main/first-passed", func(row *segmentRow) {
			row.State = "passed"
		})
		firstResp, err := firstEnv.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status of first passed segment: %v", err)
		}
		if firstResp.Segments[0].BlockedBy != "none" || firstResp.Segments[0].BlockedDetail != nil {
			t.Errorf("first passed segment block = %s/%v, want none/null", firstResp.Segments[0].BlockedBy, firstResp.Segments[0].BlockedDetail)
		}
	})
}

// TestBlockedByDetailJSON checks blocked_detail null and string wire shapes.
func TestBlockedByDetailJSON(t *testing.T) {
	env := newActorTestEnv(t, nil)
	statusTestSeedTarget(t, env, nil)
	statusTestSeedSegment(t, env, "train/main/free", func(row *segmentRow) {
		row.State = "accepted"
	})
	statusTestSeedSegment(t, env, "train/main/checking", func(row *segmentRow) {
		row.State = "checking"
	})
	env.svc.statusSource = statusTestSource{
		segment: func(seg segmentRow) (segmentRuntimeInfo, error) {
			if seg.State == "checking" {
				return segmentRuntimeInfo{WaitingForCheck: "unit pending"}, nil
			}
			return segmentRuntimeInfo{}, nil
		},
	}
	resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	doc := statusTestDecodeJSON(t, resp)
	segments := doc["segments"].([]any)
	free := segments[0].(map[string]any)
	if detail, ok := free["blocked_detail"]; !ok || detail != nil {
		t.Errorf("free blocked_detail = %#v, want null", free["blocked_detail"])
	}
	checking := segments[1].(map[string]any)
	if detail, ok := checking["blocked_detail"]; !ok || detail != "unit pending" {
		t.Errorf("checking blocked_detail = %#v, want unit pending", checking["blocked_detail"])
	}
	if !strings.Contains(checking["blocked_by"].(string), "waiting_for_check") {
		t.Errorf("checking blocked_by = %#v", checking["blocked_by"])
	}
}

// TestStatusErrors checks allowed-target rejection and max-targets conflict
// propagated through status.
func TestStatusErrors(t *testing.T) {
	t.Run("disallowed target returns invalid-request", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		_, err := env.svc.Status(context.Background(), StatusRequest{Target: "feature/x"})
		if err == nil {
			t.Fatal("status of disallowed target succeeded")
		}
		code, status, ext := problemCode(t, err)
		if code != "urn:merge-train:invalid-request" || status != 400 {
			t.Errorf("problem = %s/%d, want invalid-request/400", code, status)
		}
		if ext["target"] != "feature/x" {
			t.Errorf("target extension = %v, want feature/x", ext["target"])
		}
		allowed, ok := ext["allowed_targets"].([]string)
		if !ok || !reflect.DeepEqual(allowed, []string{"main", "integ/*"}) {
			t.Errorf("allowed_targets extension = %#v", ext["allowed_targets"])
		}
		if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
			t.Errorf("BranchHead calls = %d, want 0", calls)
		}
	})

	t.Run("max targets returns conflict", func(t *testing.T) {
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.MaxTargets = 1
			gh.setBranch("main", "head-main")
			gh.setBranch("integ/x", "head-x")
		})
		env.start(t)
		_, err := env.svc.Status(context.Background(), StatusRequest{Target: "integ/x"})
		if err == nil {
			t.Fatal("status beyond max_targets succeeded")
		}
		code, status, ext := problemCode(t, err)
		if code != "urn:merge-train:conflict" || status != 409 {
			t.Errorf("problem = %s/%d, want conflict/409", code, status)
		}
		if ext["max_targets"] != 1 {
			t.Errorf("max_targets extension = %v, want 1", ext["max_targets"])
		}
		if calls := env.gh.branchHeadCallCount("integ/x"); calls != 0 {
			t.Errorf("BranchHead calls for rejected new target = %d, want 0", calls)
		}
	})
}

// TestStatusContextDeadlineMapsToGitHubError checks that a non-sync context deadline maps to github-error rather than timeout.
func TestStatusContextDeadlineMapsToGitHubError(t *testing.T) {
	env := newActorTestEnv(t, func(_ *Config, gh *fakeGitHub) {
		gh.setBranchError("integ/slow", context.DeadlineExceeded)
	})
	_, err := env.svc.Status(context.Background(), StatusRequest{Target: "integ/slow"})
	if err == nil {
		t.Fatal("status with a GitHub deadline succeeded")
	}
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("status error %v is not *problem.Error", err)
	}
	if perr.Status != http.StatusBadGateway || perr.Type != problem.ProblemTypePrefix+errorCodeGitHubError {
		t.Errorf("problem = status %d type %q, want github-error 502", perr.Status, perr.Type)
	}
	if perr.Title != "GitHub request failed" || perr.Detail != "GitHub request timed out" {
		t.Errorf("problem title/detail = %q/%q, want GitHub request failed/timed out", perr.Title, perr.Detail)
	}
	if strings.Contains(perr.Detail, "deadline") {
		t.Errorf("problem detail leaks the context error: %q", perr.Detail)
	}
}

// TestStatusCustomStatusSourceResources checks that status uses resources supplied by a custom statusSource.
func TestStatusCustomStatusSourceResources(t *testing.T) {
	inProgress := 3
	available := 1
	custom := map[string]ResourceStatus{
		"hosted": {
			MaxConcurrentJobs: statusTestIntPtr(4),
			InProgress:        &inProgress,
			Pending:           2,
			Available:         &available,
		},
		"self-hosted-gpu": {
			Online:    statusTestIntPtr(2),
			Busy:      statusTestIntPtr(1),
			Pending:   1,
			Available: statusTestIntPtr(1),
		},
	}

	t.Run("custom resources are honored", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		var requested []string
		env.svc.statusSource = statusTestSource{
			resourcesFor: func(target string) map[string]ResourceStatus {
				requested = append(requested, target)
				return custom
			},
		}
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if !reflect.DeepEqual(requested, []string{"main"}) {
			t.Errorf("statusSource.Resources targets = %v, want [main]", requested)
		}
		if !reflect.DeepEqual(resp.Resources, custom) {
			t.Errorf("resources = %+v, want custom %+v", resp.Resources, custom)
		}
		doc := statusTestDecodeJSON(t, resp)
		resourcesJSON, ok := doc["resources"].(map[string]any)
		if !ok || len(resourcesJSON) != 2 {
			t.Fatalf("resources JSON = %#v, want two custom pools", doc["resources"])
		}
		if _, ok := resourcesJSON["self-hosted-gpu"]; !ok {
			t.Errorf("resources JSON lacks custom pool: %#v", resourcesJSON)
		}
	})

	t.Run("default resources remain when statusSource is unset", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		statusTestSeedTarget(t, env, nil)
		resp, err := env.svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		want := defaultStatusSource{cfg: env.svc.cfg}.Resources("main")
		if !reflect.DeepEqual(resp.Resources, want) {
			t.Errorf("resources = %+v, want default %+v", resp.Resources, want)
		}
	})
}
