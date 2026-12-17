package l1

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/problem"
	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

func protectionStart(t *testing.T) (*testkit.Harness, context.Context, string) {
	t.Helper()
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL1),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	h.Start()
	ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
	t.Cleanup(cancel)
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("initial TickNow(main): %v", err)
	}
	return h, ctx, h.Repo().Head("main")
}

func protectionSubmitChecking(t *testing.T, h *testkit.Harness, ctx context.Context, base, branch string) (int64, string) {
	t.Helper()
	wt := h.Repo().Worktree("protection-" + branch)
	head := wt.Commit("train/main/"+branch, map[string]string{"protection.txt": branch + "\n"})
	wt.Push("train/main/" + branch)
	submitted, err := h.Service().Submit(ctx, train.SubmitRequest{
		Target:      "main",
		Branch:      "train/main/" + branch,
		Head:        head,
		Base:        base,
		Tag:         "protection",
		RequestedBy: "session-a",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow starting checks: %v", err)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(submitted.SegmentID), "checking")
	return submitted.SegmentID, head
}

func protectionStatus(t *testing.T, h *testkit.Harness, ctx context.Context) train.StatusResponse {
	t.Helper()
	status, err := h.Service().Status(ctx, train.StatusRequest{Target: "main"})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	return status
}

func protectionSegment(t *testing.T, status train.StatusResponse, id int64) train.SegmentStatus {
	t.Helper()
	for _, seg := range status.Segments {
		if seg.SegmentID == id {
			return seg
		}
	}
	t.Fatalf("segment %d not found in status %+v", id, status)
	return train.SegmentStatus{}
}

func protectionPatchStatuses(h *testkit.Harness) []int {
	var statuses []int
	for _, req := range h.GitHub().Requests() {
		if req.Method == "PATCH" && strings.HasSuffix(req.Path, "/git/refs/heads/main") {
			statuses = append(statuses, req.Status)
		}
	}
	return statuses
}

func protectionDecodeEvents(t *testing.T, events []train.Event) []testkit.Event {
	t.Helper()
	raw, err := json.Marshal(events)
	if err != nil {
		t.Fatalf("marshaling train events: %v", err)
	}
	var decoded []testkit.Event
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decoding testkit events: %v", err)
	}
	return decoded
}

// TestProtectionRejectsLanding checks that a protected target keeps the segment passed and reports branch-protected.
func TestProtectionRejectsLanding(t *testing.T) {
	h, ctx, base := protectionStart(t)
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID: 3101, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 3201,
	})
	id, head := protectionSubmitChecking(t, h, ctx, base, "protected")
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID: 3102, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 3202,
	})
	beforeStatus := protectionStatus(t, h, ctx)
	beforeSeg := protectionSegment(t, beforeStatus, id)
	if beforeStatus.NextBase != head || beforeSeg.Base != base || beforeSeg.Head != head {
		t.Fatalf("status before landing = next_base %q segment base %q head %q, want %q %q %q",
			beforeStatus.NextBase, beforeSeg.Base, beforeSeg.Head, head, base, head)
	}
	h.GitHub().SetPushRestriction("main", "block direct pushes")

	_, err := h.Service().Sync(ctx, train.SyncRequest{Target: "main"})
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("Sync error = %T %v, want *problem.Error", err, err)
	}
	if perr.Status != 409 || perr.Type != "urn:merge-train:branch-protected" {
		t.Fatalf("Sync problem = status %d type %q detail %q, want 409 branch-protected", perr.Status, perr.Type, perr.Detail)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(id), "passed")

	status := protectionStatus(t, h, ctx)
	seg := protectionSegment(t, status, id)
	if seg.State != "passed" {
		t.Fatalf("segment state = %q, want passed", seg.State)
	}
	if seg.BlockedBy != "branch_protected" {
		t.Fatalf("segment blocked_by = %q, want branch_protected", seg.BlockedBy)
	}
	if seg.BlockedDetail == nil || !strings.Contains(strings.ToLower(*seg.BlockedDetail), "protected") {
		t.Fatalf("segment blocked_detail = %v, want branch protection detail", seg.BlockedDetail)
	}
	if status.TargetHead != base {
		t.Fatalf("target head = %s, want unchanged %s", status.TargetHead, base)
	}
	if status.NextBase != beforeStatus.NextBase || status.NextBase != head {
		t.Fatalf("next_base = %q, want unchanged %q (before %q)", status.NextBase, head, beforeStatus.NextBase)
	}
	if seg.Base != beforeSeg.Base || seg.Base != base {
		t.Fatalf("segment base = %q, want unchanged %q (before %q)", seg.Base, base, beforeSeg.Base)
	}
	if seg.Head != beforeSeg.Head || seg.Head != head {
		t.Fatalf("segment head = %q, want unchanged %q (before %q)", seg.Head, head, beforeSeg.Head)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != base {
		t.Fatalf("remote main head = %q (exists=%t), want unchanged %s", remote, ok, base)
	}

	eventsResp, err := h.Service().Events(ctx, train.EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	decoded := protectionDecodeEvents(t, eventsResp.Events)
	testkit.RequireEvent(t, decoded, "segment_passed", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == id
	})
	for _, event := range decoded {
		if event.Type == "segment_landed" && event.SegmentID != nil && *event.SegmentID == id {
			t.Fatalf("unexpected segment_landed event after protected rejection: %+v", event)
		}
	}

	patches := protectionPatchStatuses(h)
	if len(patches) == 0 || patches[len(patches)-1] != 422 {
		t.Fatalf("PATCH main statuses = %v, want last 422", patches)
	}
	var actionStatus, actionResult string
	db := h.ReadOnlyDB()
	if err := db.QueryRowContext(ctx,
		"SELECT status, result FROM actions WHERE kind = ? ORDER BY id DESC LIMIT 1", "land",
	).Scan(&actionStatus, &actionResult); err != nil {
		t.Fatalf("reading land action: %v", err)
	}
	if actionStatus != "failed" || !strings.Contains(actionResult, `"error_kind":"branch-protected"`) {
		t.Fatalf("land action = status %q result %s, want failed branch-protected", actionStatus, actionResult)
	}

	h.GitHub().SetPushRestriction("main", "")
	if _, err := h.Service().Sync(ctx, train.SyncRequest{Target: "main"}); err != nil {
		t.Fatalf("Sync after clearing push restriction: %v", err)
	}
	h.WaitIdle()
	testkit.RequireSegmentState(t, h, int(id), "landed")

	status = protectionStatus(t, h, ctx)
	if status.TargetHead != head || status.NextBase != head || len(status.Segments) != 0 {
		t.Fatalf("status after retry = %+v, want target/next_base %s with no open segments", status, head)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head {
		t.Fatalf("remote main head = %q (exists=%t), want %s", remote, ok, head)
	}
	patches = protectionPatchStatuses(h)
	if len(patches) < 2 || patches[len(patches)-1] != 200 {
		t.Fatalf("PATCH main statuses after clearing restriction = %v, want retry ending in 200", patches)
	}
	eventsResp, err = h.Service().Events(ctx, train.EventsRequest{Target: "main", Since: "0"})
	if err != nil {
		t.Fatalf("Events after retry: %v", err)
	}
	decoded = protectionDecodeEvents(t, eventsResp.Events)
	testkit.RequireEvent(t, decoded, "segment_landed", func(event testkit.Event) bool {
		return event.SegmentID != nil && *event.SegmentID == id && event.Target == "main"
	})
}
