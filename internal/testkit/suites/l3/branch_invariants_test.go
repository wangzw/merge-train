package l3

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

const (
	branchInvariantsPollInterval   = time.Hour
	branchInvariantsHarnessTimeout = testkit.HangTimeout
	branchInvariantsHTTPTimeout    = testkit.HangTimeout
)

// TestBranchInvariants covers branch-change cascades, idempotent and cross-mode submissions,
// urgent capacity checks, and invalid-state rejections that leave state unchanged.
func TestBranchInvariants(t *testing.T) {
	t.Run("head change voids segment and successors", branchInvariantsHeadChangeCascade)
	t.Run("missing branch voids segment and successors", branchInvariantsMissingBranchCascade)
	t.Run("normal submit replay is idempotent", branchInvariantsNormalIdempotent)
	t.Run("urgent submit replay does not re-void later segment", branchInvariantsUrgentIdempotent)
	t.Run("submit mode conflict names branch in flight", branchInvariantsCrossModeConflict)
	t.Run("other target does not hit idempotent shortcut", branchInvariantsOtherTargetNoShortcut)
	t.Run("same branch new head conflicts and resubmits after cancel", branchInvariantsSameBranchNewHead)
	t.Run("nonlinear and merge commits are rejected", branchInvariantsLinearRejections)
	t.Run("urgent tail and capacity after voiding", branchInvariantsUrgentCapacity)
	t.Run("normal capacity rejection and cancellation", branchInvariantsNormalCapacity)
	t.Run("branch change closes check requests and cancels runs", branchInvariantsBranchChangeCleanup)
	t.Run("commit status failure retry is invalid state", branchInvariantsCommitStatusRetry)
	t.Run("paused target rejects urgent submit", branchInvariantsPausedUrgent)
	t.Run("broken target rejects normal retry", branchInvariantsBrokenRetry)
	t.Run("landed segment cancel is invalid state", branchInvariantsLandedCancel)
	t.Run("voided segment cancel is invalid state", branchInvariantsVoidedCancel)
}

// branchInvariantsHeadChangeCascade checks a rewritten segment branch head voids the segment
// with reason branch_changed and every later segment with reason superseded.
func branchInvariantsHeadChangeCascade(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t)
	base := baseStatus.TargetHead
	branches := []string{
		"train/main/inv-head-1",
		"train/main/inv-head-2",
		"train/main/inv-head-3",
	}
	heads := make([]string, 0, len(branches))
	previous := base
	for i, branch := range branches {
		head := git.commitFrom(branch, previous, fmt.Sprintf("head segment %d", i+1))
		resp := api.requireSubmit(branchInvariantsSubmitRequest{
			Target:      "main",
			Branch:      branch,
			Head:        head,
			Base:        previous,
			Tag:         fmt.Sprintf("head-%d", i+1),
			RequestedBy: "session-a",
		})
		if resp.SegmentID != int64(i+1) || resp.State != "accepted" || resp.Position != i+1 ||
			resp.VoidedSegments == nil || len(resp.VoidedSegments) != 0 {
			t.Fatalf("submit %d response = %+v, want accepted segment %d at position %d with empty voided_segments", i+1, resp, i+1, i+1)
		}
		heads = append(heads, head)
		previous = head
	}

	rewritten := git.commitFrom("train/main/inv-head-rewrite", base, "rewritten first segment")
	h.Repo().ForcePush(branches[0], rewritten)
	h.WaitIdle()

	status := api.status("main")
	if status.TargetHead != base || status.NextBase != base || len(status.Segments) != 0 {
		t.Fatalf("status after branch head change = %+v, want target_head=%s next_base=%s with no open segments", status, base, base)
	}
	if remote, ok := h.Repo().RemoteHead(branches[0]); !ok || remote != rewritten {
		t.Fatalf("remote %s = %q (exists=%t), want rewritten head %s preserved", branches[0], remote, ok, rewritten)
	}
	for i := 1; i < len(branches); i++ {
		if remote, ok := h.Repo().RemoteHead(branches[i]); !ok || remote != heads[i] {
			t.Fatalf("remote %s = %q (exists=%t), want unchanged %s", branches[i], remote, ok, heads[i])
		}
	}

	page := api.events("main")
	if len(page.Events) != 6 {
		t.Fatalf("events after branch head change cascade = %d, want 6 (3 accepted and 3 voided)", len(page.Events))
	}
	voided := branchInvariantsEventsByType(page.Events, "segment_voided")
	if len(voided) != len(branches) {
		t.Fatalf("segment_voided events = %d, want %d", len(voided), len(branches))
	}
	wantReasons := []string{"branch_changed", "superseded", "superseded"}
	for i, event := range voided {
		id := int64(i + 1)
		if event.SegmentID == nil || *event.SegmentID != id {
			t.Fatalf("voided event %d segment_id = %v, want %d", i, event.SegmentID, id)
		}
		if event.Target != "main" {
			t.Fatalf("voided event %d target = %q, want main", i, event.Target)
		}
		if got := branchInvariantsEventString(t, event, "reason"); got != wantReasons[i] {
			t.Fatalf("segment %d void reason = %q, want %q", id, got, wantReasons[i])
		}
		if got := branchInvariantsEventString(t, event, "next_base"); got != base {
			t.Fatalf("segment %d void next_base = %q, want common next_base %q", id, got, base)
		}
		if got := branchInvariantsEventString(t, event, "by"); got != "system" {
			t.Fatalf("segment %d void by = %q, want system", id, got)
		}
		if got := branchInvariantsEventString(t, event, "reason_detail"); got != "" {
			t.Fatalf("segment %d automatic void reason_detail = %q, want empty", id, got)
		}
		if got := branchInvariantsEventString(t, event, "branch"); got != branches[i] {
			t.Fatalf("segment %d void branch = %q, want %q", id, got, branches[i])
		}
		if got := branchInvariantsEventString(t, event, "head"); got != heads[i] {
			t.Fatalf("segment %d void head = %q, want %q", id, got, heads[i])
		}
		state, ended := branchInvariantsSegmentEnded(t, h, id)
		if state != "voided" || !ended {
			t.Fatalf("segment %d row state=%q ended=%t, want voided and ended", id, state, ended)
		}
	}
}

// branchInvariantsMissingBranchCascade checks a missing segment branch voids the segment and
// successors while preserving the earlier open segment and rolling next_base back to its head.
func branchInvariantsMissingBranchCascade(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t)
	base := baseStatus.TargetHead
	branches := []string{
		"train/main/inv-missing-1",
		"train/main/inv-missing-2",
		"train/main/inv-missing-3",
	}
	heads := make([]string, 0, len(branches))
	previous := base
	for i, branch := range branches {
		head := git.commitFrom(branch, previous, fmt.Sprintf("missing segment %d", i+1))
		resp := api.requireSubmit(branchInvariantsSubmitRequest{
			Target:      "main",
			Branch:      branch,
			Head:        head,
			Base:        previous,
			Tag:         fmt.Sprintf("missing-%d", i+1),
			RequestedBy: "session-a",
		})
		if resp.SegmentID != int64(i+1) || resp.State != "accepted" || resp.Position != i+1 {
			t.Fatalf("submit %d response = %+v, want accepted segment %d at position %d", i+1, resp, i+1, i+1)
		}
		heads = append(heads, head)
		previous = head
	}

	h.Repo().DeleteBranch(branches[1])
	h.WaitIdle()

	status := api.status("main")
	if status.TargetHead != base {
		t.Fatalf("target_head = %q, want %q", status.TargetHead, base)
	}
	if len(status.Segments) != 1 || status.Segments[0].SegmentID != 1 {
		t.Fatalf("open segments after missing branch = %+v, want only segment 1", status.Segments)
	}
	if status.NextBase != heads[0] {
		t.Fatalf("next_base = %q, want previous open segment head %q", status.NextBase, heads[0])
	}
	if state, ended := branchInvariantsSegmentEnded(t, h, 1); ended || state == "voided" {
		t.Fatalf("segment 1 state=%q ended=%t after cascade, want still open", state, ended)
	}

	page := api.events("main")
	if len(page.Events) != 5 {
		t.Fatalf("events after missing branch cascade = %d, want 5 (3 accepted and 2 voided)", len(page.Events))
	}
	voided := branchInvariantsEventsByType(page.Events, "segment_voided")
	if len(voided) != 2 {
		t.Fatalf("segment_voided events = %d, want 2", len(voided))
	}
	wantIDs := []int64{2, 3}
	wantReasons := []string{"branch_changed", "superseded"}
	for i, event := range voided {
		id := wantIDs[i]
		if event.SegmentID == nil || *event.SegmentID != id {
			t.Fatalf("voided event %d segment_id = %v, want %d", i, event.SegmentID, id)
		}
		if event.Target != "main" {
			t.Fatalf("voided event segment %d target = %q, want main", id, event.Target)
		}
		if got := branchInvariantsEventString(t, event, "reason"); got != wantReasons[i] {
			t.Fatalf("segment %d void reason = %q, want %q", id, got, wantReasons[i])
		}
		if got := branchInvariantsEventString(t, event, "next_base"); got != heads[0] {
			t.Fatalf("segment %d void next_base = %q, want common next_base %q", id, got, heads[0])
		}
		if got := branchInvariantsEventString(t, event, "by"); got != "system" {
			t.Fatalf("segment %d void by = %q, want system", id, got)
		}
		if got := branchInvariantsEventString(t, event, "reason_detail"); got != "" {
			t.Fatalf("segment %d automatic void reason_detail = %q, want empty", id, got)
		}
		if got := branchInvariantsEventString(t, event, "branch"); got != branches[i+1] {
			t.Fatalf("segment %d void branch = %q, want %q", id, got, branches[i+1])
		}
		if got := branchInvariantsEventString(t, event, "head"); got != heads[i+1] {
			t.Fatalf("segment %d void head = %q, want %q", id, got, heads[i+1])
		}
		if state, ended := branchInvariantsSegmentEnded(t, h, id); state != "voided" || !ended {
			t.Fatalf("segment %d row state=%q ended=%t, want voided and ended", id, state, ended)
		}
	}
}

// branchInvariantsNormalIdempotent checks an identical normal submit returns the existing segment
// without appending events or changing later open segments.
func branchInvariantsNormalIdempotent(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t,
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
	)
	base := baseStatus.TargetHead
	firstBranch := "train/main/inv-normal-idem-1"
	firstHead := git.commitFrom(firstBranch, base, "normal idempotent one")
	firstRequest := branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      firstBranch,
		Head:        firstHead,
		Base:        base,
		Tag:         "idem-one",
		RequestedBy: "alice",
	}
	firstResponse := api.requireSubmit(firstRequest)
	if firstResponse.SegmentID != 1 || firstResponse.State != "accepted" || firstResponse.Position != 1 ||
		firstResponse.VoidedSegments == nil || len(firstResponse.VoidedSegments) != 0 {
		t.Fatalf("first submit response = %+v, want accepted segment 1 at position 1 with empty voided_segments", firstResponse)
	}

	secondBranch := "train/main/inv-normal-idem-2"
	secondHead := git.commitFrom(secondBranch, firstHead, "normal idempotent two")
	secondResponse := api.requireSubmit(branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      secondBranch,
		Head:        secondHead,
		Base:        firstHead,
		RequestedBy: "bob",
	})
	if secondResponse.SegmentID != 2 || secondResponse.State != "accepted" || secondResponse.Position != 2 {
		t.Fatalf("second submit response = %+v, want accepted segment 2 at position 2", secondResponse)
	}

	statusBefore := api.status("main")
	eventsBefore := api.events("main")
	replayStatus, replayBody := api.submit(firstRequest)
	if replayStatus != http.StatusOK {
		t.Fatalf("idempotent normal replay status = %d body=%s, want 200", replayStatus, replayBody)
	}
	replay := branchInvariantsDecode[branchInvariantsSubmitResponse](t, replayBody)
	if replay.SegmentID != firstResponse.SegmentID || replay.State != "accepted" || replay.Position != 1 ||
		replay.Cursor != statusBefore.Cursor || replay.VoidedSegments == nil || len(replay.VoidedSegments) != 0 {
		t.Fatalf("idempotent response = %+v, want segment %d accepted position 1 cursor %d with empty voided_segments",
			replay, firstResponse.SegmentID, statusBefore.Cursor)
	}
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if got := len(branchInvariantsEventsByType(eventsBefore.Events, "segment_accepted")); got != 2 {
		t.Fatalf("segment_accepted events = %d, want 2", got)
	}
	if state := branchInvariantsSegmentState(t, h, 2); state != "accepted" {
		t.Fatalf("later segment 2 state = %q, want accepted", state)
	}
}

// branchInvariantsUrgentIdempotent checks an urgent replay returns the original segment with empty
// voided_segments and does not void a segment submitted after the urgent insert.
func branchInvariantsUrgentIdempotent(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t,
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
	)
	base := baseStatus.TargetHead
	firstBranch := "train/main/inv-urgent-idem-1"
	firstHead := git.commitFrom(firstBranch, base, "urgent idempotent first")
	firstResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: firstBranch, Head: firstHead, Base: base, RequestedBy: "alice",
	})
	if firstResp.SegmentID != 1 || firstResp.Position != 1 {
		t.Fatalf("first submit response = %+v, want segment 1 position 1", firstResp)
	}
	secondBranch := "train/main/inv-urgent-idem-2"
	secondHead := git.commitFrom(secondBranch, firstHead, "urgent idempotent second")
	secondResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: secondBranch, Head: secondHead, Base: firstHead, RequestedBy: "bob",
	})
	if secondResp.SegmentID != 2 || secondResp.Position != 2 {
		t.Fatalf("second submit response = %+v, want segment 2 position 2", secondResp)
	}
	thirdBranch := "train/main/inv-urgent-idem-3"
	thirdHead := git.commitFrom(thirdBranch, secondHead, "urgent idempotent third")
	thirdResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: thirdBranch, Head: thirdHead, Base: secondHead, RequestedBy: "carol",
	})
	if thirdResp.SegmentID != 3 || thirdResp.Position != 3 {
		t.Fatalf("third submit response = %+v, want segment 3 position 3", thirdResp)
	}

	urgentBranch := "train/main/inv-urgent-idem-urgent"
	urgentHead := git.commitFrom(urgentBranch, firstHead, "urgent fix")
	urgentRequest := branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      urgentBranch,
		Head:        urgentHead,
		Base:        firstHead,
		Tag:         "hotfix-1",
		RequestedBy: "alice",
		Mode:        "urgent",
		Reason:      "security fix must land first",
	}
	urgentResponse := api.requireSubmit(urgentRequest)
	if urgentResponse.SegmentID != 4 || urgentResponse.State != "accepted" || urgentResponse.Position != 2 ||
		!reflect.DeepEqual(urgentResponse.VoidedSegments, []int64{2, 3}) {
		t.Fatalf("urgent insert response = %+v, want accepted segment 4 at position 2 voiding [2 3]", urgentResponse)
	}

	eventsAfterUrgent := api.events("main")
	for _, id := range []int64{2, 3} {
		event := branchInvariantsEventForSegment(t, eventsAfterUrgent.Events, "segment_voided", id)
		if event.Target != "main" {
			t.Fatalf("segment %d void event target = %q, want main", id, event.Target)
		}
		if got := branchInvariantsEventString(t, event, "reason"); got != "urgent_insert" {
			t.Fatalf("segment %d void reason = %q, want urgent_insert", id, got)
		}
		if got := branchInvariantsEventString(t, event, "reason_detail"); got != urgentRequest.Reason {
			t.Fatalf("segment %d void reason_detail = %q, want %q", id, got, urgentRequest.Reason)
		}
		if got := branchInvariantsEventString(t, event, "by"); got != "alice" {
			t.Fatalf("segment %d void by = %q, want alice", id, got)
		}
		if got := branchInvariantsEventString(t, event, "next_base"); got != urgentHead {
			t.Fatalf("segment %d void next_base = %q, want %q", id, got, urgentHead)
		}
		if state, ended := branchInvariantsSegmentEnded(t, h, id); state != "voided" || !ended {
			t.Fatalf("segment %d row state=%q ended=%t, want voided and ended", id, state, ended)
		}
	}
	acceptedEvent := branchInvariantsEventForSegment(t, eventsAfterUrgent.Events, "segment_accepted", 4)
	if got := branchInvariantsEventString(t, acceptedEvent, "kind"); got != "urgent" {
		t.Fatalf("urgent accepted kind = %q, want urgent", got)
	}
	if got := branchInvariantsEventString(t, acceptedEvent, "reason"); got != urgentRequest.Reason {
		t.Fatalf("urgent accepted reason = %q, want %q", got, urgentRequest.Reason)
	}
	if got := branchInvariantsEventString(t, acceptedEvent, "requested_by"); got != "alice" {
		t.Fatalf("urgent accepted requested_by = %q, want alice", got)
	}
	if got := branchInvariantsEventInt64Slice(t, acceptedEvent, "voided_segments"); !reflect.DeepEqual(got, []int64{2, 3}) {
		t.Fatalf("urgent accepted voided_segments = %v, want [2 3]", got)
	}

	laterBranch := "train/main/inv-urgent-idem-later"
	laterHead := git.commitFrom(laterBranch, urgentHead, "later work after urgent")
	laterResponse := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: laterBranch, Head: laterHead, Base: urgentHead, Tag: "later", RequestedBy: "bob",
	})
	if laterResponse.SegmentID != 5 || laterResponse.State != "accepted" || laterResponse.Position != 3 {
		t.Fatalf("later submit response = %+v, want accepted segment 5 at position 3", laterResponse)
	}

	statusBefore := api.status("main")
	if ids := branchInvariantsSegmentIDs(statusBefore); !reflect.DeepEqual(ids, []int64{1, 4, 5}) {
		t.Fatalf("open segment ids = %v, want [1 4 5]", ids)
	}
	eventsBefore := api.events("main")
	if len(eventsBefore.Events) != 7 {
		t.Fatalf("events after urgent insert and later submit = %d, want 7", len(eventsBefore.Events))
	}

	replayStatus, replayBody := api.submit(urgentRequest)
	if replayStatus != http.StatusOK {
		t.Fatalf("idempotent urgent replay status = %d body=%s, want 200", replayStatus, replayBody)
	}
	replay := branchInvariantsDecode[branchInvariantsSubmitResponse](t, replayBody)
	if replay.SegmentID != urgentResponse.SegmentID || replay.State != "accepted" || replay.Position != 2 ||
		replay.Cursor != statusBefore.Cursor || replay.VoidedSegments == nil || len(replay.VoidedSegments) != 0 {
		t.Fatalf("urgent replay response = %+v, want segment %d accepted position 2 cursor %d with empty voided_segments",
			replay, urgentResponse.SegmentID, statusBefore.Cursor)
	}
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if state := branchInvariantsSegmentState(t, h, 5); state != "accepted" {
		t.Fatalf("later segment 5 state = %q, want accepted after urgent replay", state)
	}
}

// branchInvariantsCrossModeConflict checks an open branch conflicts with a submit using the other mode
// while urgent insertion at the queue tail remains accepted without voiding anything.
func branchInvariantsCrossModeConflict(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t,
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
	)
	base := baseStatus.TargetHead
	normalBranch := "train/main/inv-mode-normal"
	normalHead := git.commitFrom(normalBranch, base, "normal segment")
	normalResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: normalBranch, Head: normalHead, Base: base, RequestedBy: "alice",
	})
	if normalResp.SegmentID != 1 || normalResp.State != "accepted" || normalResp.Position != 1 {
		t.Fatalf("normal submit response = %+v, want segment 1 accepted position 1", normalResp)
	}

	statusBefore := api.status("main")
	eventsBefore := api.events("main")
	status, body := api.submit(branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      normalBranch,
		Head:        normalHead,
		Base:        base,
		Mode:        "urgent",
		Reason:      "switch mode for an open normal segment",
		RequestedBy: "alice",
	})
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "conflict")
	problem.requireInt(t, "branch_in_flight", normalResp.SegmentID)
	problem.requireString(t, "next_base", normalHead)
	problem.requireStrings(t, "insert_points", []string{base, normalHead})
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if state := branchInvariantsSegmentState(t, h, 1); state != "accepted" {
		t.Fatalf("segment 1 state after mode conflict = %q, want accepted", state)
	}

	urgentBranch := "train/main/inv-mode-urgent"
	urgentHead := git.commitFrom(urgentBranch, normalHead, "urgent tail segment")
	urgentResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      urgentBranch,
		Head:        urgentHead,
		Base:        normalHead,
		Mode:        "urgent",
		Reason:      "urgent at queue tail",
		RequestedBy: "alice",
	})
	if urgentResp.SegmentID != 2 || urgentResp.State != "accepted" || urgentResp.Position != 2 ||
		urgentResp.VoidedSegments == nil || len(urgentResp.VoidedSegments) != 0 {
		t.Fatalf("urgent tail response = %+v, want accepted segment 2 at position 2 with empty voided_segments", urgentResp)
	}

	statusBefore = api.status("main")
	eventsBefore = api.events("main")
	status, body = api.submit(branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      urgentBranch,
		Head:        urgentHead,
		Base:        urgentHead,
		RequestedBy: "bob",
	})
	problem = branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "conflict")
	problem.requireInt(t, "branch_in_flight", urgentResp.SegmentID)
	problem.requireAbsent(t, "next_base", "insert_points")
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if state := branchInvariantsSegmentState(t, h, 2); state != "accepted" {
		t.Fatalf("segment 2 state after reverse mode conflict = %q, want accepted", state)
	}
}

// branchInvariantsOtherTargetNoShortcut checks the same branch and head submitted to another
// target does not return the existing segment, and the other target accepts its own branch.
func branchInvariantsOtherTargetNoShortcut(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t,
		testkit.WithConfigOverride("train.allowed-targets", []string{"main", "release"}),
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
	)
	base := baseStatus.TargetHead
	h.Repo().ForcePush("release", base)
	releaseStatus := api.status("release")
	if releaseStatus.TargetHead != base || releaseStatus.NextBase != base || releaseStatus.Cursor != 0 {
		t.Fatalf("initial release status = %+v, want target_head and next_base %s with cursor 0", releaseStatus, base)
	}

	mainBranch := "train/main/inv-other-target"
	mainHead := git.commitFrom(mainBranch, base, "main target branch")
	firstResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      mainBranch,
		Head:        mainHead,
		Base:        base,
		RequestedBy: "alice",
	})
	if firstResp.SegmentID != 1 || firstResp.State != "accepted" || firstResp.Position != 1 {
		t.Fatalf("main submit response = %+v, want segment 1 accepted position 1", firstResp)
	}

	mainStatusBefore := api.status("main")
	mainEventsBefore := api.events("main")
	releaseStatusBefore := api.status("release")
	releaseEventsBefore := api.events("release")

	status, body := api.submit(branchInvariantsSubmitRequest{
		Target:      "release",
		Branch:      mainBranch,
		Head:        mainHead,
		Base:        base,
		RequestedBy: "alice",
	})
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusBadRequest, "invalid-request")
	if !strings.Contains(strings.ToLower(problem.Title+" "+problem.Detail), "branch") {
		t.Fatalf("other target problem = title %q detail %q, want branch prefix detail", problem.Title, problem.Detail)
	}
	problem.requireInt(t, "branch_in_flight", firstResp.SegmentID)
	branchInvariantsRequireStatusUnchanged(t, mainStatusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, mainEventsBefore, api.events("main"))
	branchInvariantsRequireStatusUnchanged(t, releaseStatusBefore, api.status("release"))
	branchInvariantsRequireEventsUnchanged(t, releaseEventsBefore, api.events("release"))
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM events WHERE target = ?", "release"); got != 0 {
		t.Fatalf("release events after refused same branch submit = %d, want 0", got)
	}

	releaseBranch := "train/release/inv-other-target"
	releaseHead := git.commitFrom(releaseBranch, base, "release target branch")
	releaseResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target:      "release",
		Branch:      releaseBranch,
		Head:        releaseHead,
		Base:        base,
		RequestedBy: "bob",
	})
	if releaseResp.SegmentID != 2 || releaseResp.State != "accepted" || releaseResp.Position != 1 ||
		releaseResp.VoidedSegments == nil || len(releaseResp.VoidedSegments) != 0 {
		t.Fatalf("release submit response = %+v, want accepted segment 2 at position 1 with empty voided_segments", releaseResp)
	}
	releaseAfter := api.status("release")
	if ids := branchInvariantsSegmentIDs(releaseAfter); !reflect.DeepEqual(ids, []int64{releaseResp.SegmentID}) {
		t.Fatalf("release open segments = %v, want [%d]", ids, releaseResp.SegmentID)
	}
	if releaseAfter.NextBase != releaseHead {
		t.Fatalf("release next_base = %q, want %q", releaseAfter.NextBase, releaseHead)
	}
	branchInvariantsRequireStatusUnchanged(t, mainStatusBefore, api.status("main"))
	if got := branchInvariantsSegmentState(t, h, 1); got != "accepted" {
		t.Fatalf("main segment 1 state = %q, want accepted", got)
	}
}

// branchInvariantsSameBranchNewHead checks a new head on an open branch conflicts until the old
// segment is cancelled, after which the new head can be submitted.
func branchInvariantsSameBranchNewHead(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t,
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
	)
	base := baseStatus.TargetHead
	branch := "train/main/inv-same-branch"
	firstHead := git.commitFrom(branch, base, "same branch version one")
	firstResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: branch, Head: firstHead, Base: base, RequestedBy: "alice",
	})
	if firstResp.SegmentID != 1 || firstResp.State != "accepted" || firstResp.Position != 1 {
		t.Fatalf("first submit response = %+v, want segment 1 accepted position 1", firstResp)
	}

	secondHead := git.commitFrom(branch, firstHead, "same branch version two")
	if secondHead == firstHead {
		t.Fatalf("advanced branch head %q equals previous head", secondHead)
	}
	statusBefore := api.status("main")
	eventsBefore := api.events("main")
	status, body := api.submit(branchInvariantsSubmitRequest{
		Target: "main", Branch: branch, Head: secondHead, Base: firstHead, RequestedBy: "alice",
	})
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "conflict")
	problem.requireInt(t, "branch_in_flight", firstResp.SegmentID)
	problem.requireAbsent(t, "next_base", "actual_head")
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if state := branchInvariantsSegmentState(t, h, 1); state != "accepted" {
		t.Fatalf("segment 1 state after same branch conflict = %q, want accepted", state)
	}

	cancelResp := api.requireCancel(firstResp.SegmentID, "rebuild against new next_base", "alice")
	if cancelResp.NextBase != base || !reflect.DeepEqual(cancelResp.VoidedSegments, []int64{firstResp.SegmentID}) {
		t.Fatalf("cancel response = %+v, want next_base %s voiding [%d]", cancelResp, base, firstResp.SegmentID)
	}
	resubmitResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: branch, Head: secondHead, Base: base, RequestedBy: "alice",
	})
	if resubmitResp.SegmentID != 2 || resubmitResp.State != "accepted" || resubmitResp.Position != 1 ||
		resubmitResp.VoidedSegments == nil || len(resubmitResp.VoidedSegments) != 0 {
		t.Fatalf("resubmit response = %+v, want accepted segment 2 position 1 with empty voided_segments", resubmitResp)
	}
	if state := branchInvariantsSegmentState(t, h, 1); state != "voided" {
		t.Fatalf("old segment 1 state = %q, want voided", state)
	}
	if state := branchInvariantsSegmentState(t, h, 2); state != "accepted" {
		t.Fatalf("new segment 2 state = %q, want accepted", state)
	}
}

// branchInvariantsLinearRejections checks normal submits with a non-descendant head or a merge
// commit are refused as conflicts without changing the open queue.
func branchInvariantsLinearRejections(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t,
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
	)
	base := baseStatus.TargetHead
	firstBranch := "train/main/inv-linear-first"
	firstHead := git.commitFrom(firstBranch, base, "linear first")
	firstResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: firstBranch, Head: firstHead, Base: base, RequestedBy: "alice",
	})
	if firstResp.SegmentID != 1 || firstResp.State != "accepted" || firstResp.Position != 1 {
		t.Fatalf("first submit response = %+v, want segment 1 accepted position 1", firstResp)
	}

	siblingBranch := "train/main/inv-linear-sibling"
	siblingHead := git.commitFrom(siblingBranch, base, "linear sibling")
	statusBefore := api.status("main")
	eventsBefore := api.events("main")
	status, body := api.submit(branchInvariantsSubmitRequest{
		Target: "main", Branch: siblingBranch, Head: siblingHead, Base: firstHead, RequestedBy: "alice",
	})
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "conflict")
	if !strings.Contains(strings.ToLower(problem.Title+" "+problem.Detail), "ancestor") {
		t.Fatalf("non-descendant conflict problem = title %q detail %q, want ancestor detail", problem.Title, problem.Detail)
	}
	problem.requireAbsent(t, "next_base", "insert_points", "actual_head", "branch_in_flight", "capacity", "current_target_head")
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if got := branchInvariantsSegmentState(t, h, 1); got != "accepted" {
		t.Fatalf("segment 1 state after non-descendant rejection = %q, want accepted", got)
	}

	mergeInto := "train/main/inv-linear-merge"
	mergeFrom := "train/main/inv-linear-side"
	mergeHead := git.mergeBranch(mergeInto, mergeFrom, firstHead)
	status, body = api.submit(branchInvariantsSubmitRequest{
		Target: "main", Branch: mergeInto, Head: mergeHead, Base: firstHead, RequestedBy: "alice",
	})
	problem = branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "conflict")
	if !strings.Contains(strings.ToLower(problem.Title+" "+problem.Detail), "merge") {
		t.Fatalf("merge commit conflict problem = title %q detail %q, want merge commit detail", problem.Title, problem.Detail)
	}
	problem.requireAbsent(t, "next_base", "insert_points", "actual_head", "branch_in_flight", "capacity", "current_target_head")
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM segments"); got != 1 {
		t.Fatalf("segments count after linear rejections = %d, want 1", got)
	}
}

// branchInvariantsUrgentCapacity checks urgent insertion at the queue tail and capacity checks
// computed from the open segments remaining after the insertion voids later segments.
func branchInvariantsUrgentCapacity(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t,
		testkit.WithConfigOverride("train.train-capacity", 2),
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
	)
	base := baseStatus.TargetHead
	firstBranch := "train/main/inv-cap-1"
	firstHead := git.commitFrom(firstBranch, base, "capacity first")
	firstResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: firstBranch, Head: firstHead, Base: base, RequestedBy: "alice",
	})
	if firstResp.SegmentID != 1 || firstResp.State != "accepted" || firstResp.Position != 1 {
		t.Fatalf("first submit response = %+v, want segment 1 accepted position 1", firstResp)
	}

	tailBranch := "train/main/inv-cap-tail"
	tailHead := git.commitFrom(tailBranch, firstHead, "urgent at tail")
	tailRequest := branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      tailBranch,
		Head:        tailHead,
		Base:        firstHead,
		Mode:        "urgent",
		Reason:      "tail urgent",
		RequestedBy: "alice",
	}
	tailResp := api.requireSubmit(tailRequest)
	if tailResp.SegmentID != 2 || tailResp.State != "accepted" || tailResp.Position != 2 ||
		tailResp.VoidedSegments == nil || len(tailResp.VoidedSegments) != 0 {
		t.Fatalf("urgent tail response = %+v, want accepted segment 2 position 2 with empty voided_segments", tailResp)
	}
	statusTail := api.status("main")
	if ids := branchInvariantsSegmentIDs(statusTail); !reflect.DeepEqual(ids, []int64{1, 2}) {
		t.Fatalf("open segment ids after urgent tail = %v, want [1 2]", ids)
	}
	if statusTail.NextBase != tailHead {
		t.Fatalf("next_base after urgent tail = %q, want %q", statusTail.NextBase, tailHead)
	}
	if seg := branchInvariantsFindSegment(t, statusTail, 2); seg.Kind != "urgent" || seg.State != "accepted" {
		t.Fatalf("urgent tail segment = %+v, want urgent accepted", seg)
	}
	tailAccepted := branchInvariantsEventForSegment(t, api.events("main").Events, "segment_accepted", 2)
	if got := branchInvariantsEventString(t, tailAccepted, "kind"); got != "urgent" {
		t.Fatalf("urgent tail accepted kind = %q, want urgent", got)
	}
	if got := branchInvariantsEventString(t, tailAccepted, "reason"); got != tailRequest.Reason {
		t.Fatalf("urgent tail accepted reason = %q, want %q", got, tailRequest.Reason)
	}
	if got := branchInvariantsEventInt64Slice(t, tailAccepted, "voided_segments"); len(got) != 0 {
		t.Fatalf("urgent tail accepted voided_segments = %v, want empty", got)
	}

	overflowBranch := "train/main/inv-cap-overflow"
	overflowHead := git.commitFrom(overflowBranch, tailHead, "urgent overflow")
	statusBefore := api.status("main")
	eventsBefore := api.events("main")
	status, body := api.submit(branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      overflowBranch,
		Head:        overflowHead,
		Base:        tailHead,
		Mode:        "urgent",
		Reason:      "overflow at capacity",
		RequestedBy: "alice",
	})
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "conflict")
	problem.requireInt(t, "capacity", 2)
	problem.requireString(t, "next_base", tailHead)
	problem.requireStrings(t, "insert_points", []string{base, firstHead, tailHead})
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM segments WHERE state NOT IN ('landed', 'voided')"); got != 2 {
		t.Fatalf("open segment count after capacity conflict = %d, want 2", got)
	}

	middleBranch := "train/main/inv-cap-middle"
	middleHead := git.commitFrom(middleBranch, firstHead, "insert after first")
	middleRequest := branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      middleBranch,
		Head:        middleHead,
		Base:        firstHead,
		Mode:        "urgent",
		Reason:      "free capacity by voiding the tail",
		RequestedBy: "alice",
	}
	middleResp := api.requireSubmit(middleRequest)
	if middleResp.SegmentID != 3 || middleResp.State != "accepted" || middleResp.Position != 2 ||
		!reflect.DeepEqual(middleResp.VoidedSegments, []int64{2}) {
		t.Fatalf("urgent middle response = %+v, want accepted segment 3 position 2 voiding [2]", middleResp)
	}
	statusAfter := api.status("main")
	if ids := branchInvariantsSegmentIDs(statusAfter); !reflect.DeepEqual(ids, []int64{1, 3}) {
		t.Fatalf("open segment ids after urgent middle = %v, want [1 3]", ids)
	}
	if statusAfter.NextBase != middleHead {
		t.Fatalf("next_base after urgent middle = %q, want %q", statusAfter.NextBase, middleHead)
	}
	if seg := branchInvariantsFindSegment(t, statusAfter, 3); seg.Kind != "urgent" {
		t.Fatalf("middle segment kind = %q, want urgent", seg.Kind)
	}
	eventsAfter := api.events("main")
	if len(eventsAfter.Events) != 4 {
		t.Fatalf("events after urgent middle = %d, want 4", len(eventsAfter.Events))
	}
	voidedTail := branchInvariantsEventForSegment(t, eventsAfter.Events, "segment_voided", 2)
	if got := branchInvariantsEventString(t, voidedTail, "reason"); got != "urgent_insert" {
		t.Fatalf("voided tail reason = %q, want urgent_insert", got)
	}
	if got := branchInvariantsEventString(t, voidedTail, "reason_detail"); got != middleRequest.Reason {
		t.Fatalf("voided tail reason_detail = %q, want %q", got, middleRequest.Reason)
	}
	if got := branchInvariantsEventString(t, voidedTail, "by"); got != "alice" {
		t.Fatalf("voided tail by = %q, want alice", got)
	}
	if got := branchInvariantsEventString(t, voidedTail, "next_base"); got != middleHead {
		t.Fatalf("voided tail next_base = %q, want %q", got, middleHead)
	}
	acceptedMiddle := branchInvariantsEventForSegment(t, eventsAfter.Events, "segment_accepted", 3)
	if got := branchInvariantsEventString(t, acceptedMiddle, "kind"); got != "urgent" {
		t.Fatalf("middle accepted kind = %q, want urgent", got)
	}
	if got := branchInvariantsEventString(t, acceptedMiddle, "reason"); got != middleRequest.Reason {
		t.Fatalf("middle accepted reason = %q, want %q", got, middleRequest.Reason)
	}
	if got := branchInvariantsEventString(t, acceptedMiddle, "base"); got != firstHead {
		t.Fatalf("middle accepted base = %q, want %q", got, firstHead)
	}
	if got := branchInvariantsEventString(t, acceptedMiddle, "head"); got != middleHead {
		t.Fatalf("middle accepted head = %q, want %q", got, middleHead)
	}
	if got := branchInvariantsEventInt64Slice(t, acceptedMiddle, "voided_segments"); !reflect.DeepEqual(got, []int64{2}) {
		t.Fatalf("middle accepted voided_segments = %v, want [2]", got)
	}
	if state := branchInvariantsSegmentState(t, h, 1); state != "accepted" {
		t.Fatalf("segment 1 state = %q, want accepted", state)
	}
	if state, ended := branchInvariantsSegmentEnded(t, h, 2); state != "voided" || !ended {
		t.Fatalf("segment 2 state=%q ended=%t, want voided and ended", state, ended)
	}
	if state := branchInvariantsSegmentState(t, h, 3); state != "accepted" {
		t.Fatalf("segment 3 state = %q, want accepted", state)
	}
}

// branchInvariantsNormalCapacity checks normal submissions reject at train capacity with the capacity
// extension and unchanged state, then accept again once a cancellation frees room.
func branchInvariantsNormalCapacity(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t,
		testkit.WithConfigOverride("train.train-capacity", 2),
		testkit.WithConfigOverride("train.self-hosted-labels", []string{"linux"}),
	)
	base := baseStatus.TargetHead
	branches := []string{
		"train/main/inv-normal-cap-1",
		"train/main/inv-normal-cap-2",
	}
	heads := make([]string, 0, len(branches))
	previous := base
	for i, branch := range branches {
		head := git.commitFrom(branch, previous, fmt.Sprintf("normal capacity segment %d", i+1))
		resp := api.requireSubmit(branchInvariantsSubmitRequest{
			Target:      "main",
			Branch:      branch,
			Head:        head,
			Base:        previous,
			Tag:         fmt.Sprintf("normal-cap-%d", i+1),
			RequestedBy: "alice",
		})
		if resp.SegmentID != int64(i+1) || resp.State != "accepted" || resp.Position != i+1 ||
			resp.VoidedSegments == nil || len(resp.VoidedSegments) != 0 {
			t.Fatalf("normal submit %d response = %+v, want accepted segment %d position %d", i+1, resp, i+1, i+1)
		}
		heads = append(heads, head)
		previous = head
	}

	overflowBranch := "train/main/inv-normal-cap-3"
	overflowHead := git.commitFrom(overflowBranch, heads[1], "normal over capacity")
	statusBefore := api.status("main")
	eventsBefore := api.events("main")
	status, body := api.submit(branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      overflowBranch,
		Head:        overflowHead,
		Base:        heads[1],
		Tag:         "normal-overflow",
		RequestedBy: "alice",
	})
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "conflict")
	if problem.Title != "train capacity reached" || problem.Detail != "open segments have reached train_capacity" {
		t.Fatalf("normal capacity problem = title %q detail %q, want train capacity reached", problem.Title, problem.Detail)
	}
	problem.requireInt(t, "capacity", 2)
	problem.requireAbsent(t, "next_base", "insert_points", "actual_head", "branch_in_flight", "current_target_head")
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM segments WHERE state NOT IN ('landed', 'voided')"); got != 2 {
		t.Fatalf("open segment count after normal capacity conflict = %d, want 2", got)
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM segments WHERE branch = ?", overflowBranch); got != 0 {
		t.Fatalf("segments for rejected branch %s = %d, want 0", overflowBranch, got)
	}

	cancelResp := api.requireCancel(1, "free train capacity", "alice")
	if cancelResp.NextBase != base || !reflect.DeepEqual(cancelResp.VoidedSegments, []int64{1, 2}) {
		t.Fatalf("cancel response = %+v, want next_base %s voiding [1 2]", cancelResp, base)
	}
	for _, id := range []int64{1, 2} {
		if state, ended := branchInvariantsSegmentEnded(t, h, id); state != "voided" || !ended {
			t.Fatalf("segment %d after cancel state=%q ended=%t, want voided and ended", id, state, ended)
		}
	}

	afterBranch := "train/main/inv-normal-cap-after"
	afterHead := git.commitFrom(afterBranch, base, "accepted after cancel")
	afterResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      afterBranch,
		Head:        afterHead,
		Base:        base,
		Tag:         "normal-after-cancel",
		RequestedBy: "alice",
	})
	if afterResp.SegmentID != 3 || afterResp.State != "accepted" || afterResp.Position != 1 ||
		afterResp.VoidedSegments == nil || len(afterResp.VoidedSegments) != 0 {
		t.Fatalf("submit after cancel response = %+v, want accepted segment 3 position 1", afterResp)
	}
	statusAfter := api.status("main")
	if ids := branchInvariantsSegmentIDs(statusAfter); !reflect.DeepEqual(ids, []int64{3}) {
		t.Fatalf("open segment ids after capacity released = %v, want [3]", ids)
	}
	if statusAfter.NextBase != afterHead {
		t.Fatalf("next_base after capacity released = %q, want %q", statusAfter.NextBase, afterHead)
	}
}

// branchInvariantsBranchChangeCleanup checks branch_changed voiding converges close_check_request
// and cancel_run actions by closing pull requests and cancelling workflow runs.
func branchInvariantsBranchChangeCleanup(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t)
	base := baseStatus.TargetHead
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID: 6100, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success", CheckSuiteID: 6101, HeadSHA: base,
	})
	branches := []string{
		"train/main/inv-cleanup-1",
		"train/main/inv-cleanup-2",
		"train/main/inv-cleanup-3",
	}
	heads := make([]string, 0, len(branches))
	previous := base
	for i, branch := range branches {
		head := git.commitFrom(branch, previous, fmt.Sprintf("cleanup segment %d", i+1))
		resp := api.requireSubmit(branchInvariantsSubmitRequest{
			Target:      "main",
			Branch:      branch,
			Head:        head,
			Base:        previous,
			Tag:         fmt.Sprintf("cleanup-%d", i+1),
			RequestedBy: "alice",
		})
		if resp.SegmentID != int64(i+1) || resp.State != "accepted" || resp.Position != i+1 {
			t.Fatalf("submit %d response = %+v, want accepted segment %d position %d", i+1, resp, i+1, i+1)
		}
		heads = append(heads, head)
		previous = head
	}
	h.WaitIdle()

	status := api.status("main")
	prBySegment := make(map[int64]int, len(branches))
	runs := make([]testkit.WorkflowRun, 0, len(branches))
	for i := range branches {
		id := int64(i + 1)
		segment := branchInvariantsFindSegment(t, status, id)
		if segment.State != "checking" || segment.CheckPR == nil || *segment.CheckPR <= 0 {
			t.Fatalf("segment %d before cleanup = %+v, want checking with check_pr", id, segment)
		}
		prBySegment[id] = *segment.CheckPR
		suiteID := int64(6200 + i)
		runID := int64(6300 + i)
		h.GitHub().SetChecks(heads[i], testkit.CheckRun{
			ID: int64(6400 + i), Name: "unit", AppID: 1, Status: "in_progress", CheckSuiteID: suiteID, HeadSHA: heads[i],
		})
		runs = append(runs, testkit.WorkflowRun{
			ID: runID, Name: "ci", Event: "pull_request", Status: "in_progress", HeadSHA: heads[i],
			CheckSuiteID: suiteID, RunAttempt: 1, URL: fmt.Sprintf("https://example.test/runs/%d", runID),
			PullRequests: []int{prBySegment[id]},
		})
		h.GitHub().SetJobs(runID, testkit.Job{ID: int64(6500 + i), RunID: runID, Name: "unit", Status: "in_progress"})
	}
	h.GitHub().SetWorkflowRuns(runs...)
	h.WaitIdle()
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM runs WHERE ended IS NULL"); got != int64(len(branches)) {
		t.Fatalf("unfinished runs before branch change = %d, want %d", got, len(branches))
	}

	rewritten := git.commitFrom("train/main/inv-cleanup-rewrite", base, "rewritten cleanup segment")
	h.Repo().ForcePush(branches[0], rewritten)
	h.WaitIdle()

	for i := range branches {
		if state, ended := branchInvariantsSegmentEnded(t, h, int64(i+1)); state != "voided" || !ended {
			t.Fatalf("segment %d after branch change state=%q ended=%t, want voided and ended", i+1, state, ended)
		}
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM actions WHERE status = 'pending'"); got != 0 {
		t.Fatalf("pending actions after branch change cleanup = %d, want 0", got)
	}
	for _, kind := range []string{"close_check_request", "cancel_run"} {
		if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM actions WHERE kind = ? AND target = 'main' AND status = 'done'", kind); got != int64(len(branches)) {
			t.Fatalf("done %s actions after branch change cleanup = %d, want %d", kind, got, len(branches))
		}
	}
	pulls := cancelFakePulls(t, h)
	for i := range branches {
		id := int64(i + 1)
		pr := prBySegment[id]
		if pulls[pr] != "closed" || !cancelPullCloseRequested(h, pr) {
			t.Fatalf("check request %d for segment %d was not closed: pulls=%v", pr, id, pulls)
		}
		runID := int64(6300 + i)
		if count := cancelRequestCount(h, http.MethodPost, fmt.Sprintf("/repos/%s/actions/runs/%d/cancel", cancelOwnerRepo, runID)); count != 1 {
			t.Fatalf("cancel requests for segment %d run %d = %d, want 1", id, runID, count)
		}
		if info := cancelFakeRun(t, h, runID); info.Status != "completed" || info.Conclusion != "cancelled" {
			t.Fatalf("fake run %d for segment %d after cleanup = %+v, want completed cancelled", runID, id, info)
		}
	}
}

// branchInvariantsCommitStatusRetry checks a failure coming only from a commit status rejects retry
// with invalid-state without changing state, while cancel still voids the failed segment.
func branchInvariantsCommitStatusRetry(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t)
	base := baseStatus.TargetHead
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "ci/status", AppID: 0})
	branch := "train/main/inv-commit-status"
	head := git.commitFrom(branch, base, "commit status segment")
	resp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: base, RequestedBy: "alice",
	})
	if resp.SegmentID != 1 || resp.State != "accepted" || resp.Position != 1 {
		t.Fatalf("submit response = %+v, want segment 1 accepted position 1", resp)
	}
	api.sync("main")
	h.WaitIdle()
	segment := branchInvariantsFindSegment(t, api.status("main"), resp.SegmentID)
	if segment.State != "checking" {
		t.Fatalf("segment state before commit status failure = %q, want checking", segment.State)
	}

	h.GitHub().SetCommitStatuses(head, testkit.Status{
		Context:     "ci/status",
		State:       "failure",
		Description: "unit failed",
		TargetURL:   "https://ci.example.test/status/1",
	})
	api.sync("main")
	segment = branchInvariantsFindSegment(t, api.status("main"), resp.SegmentID)
	if segment.State != "failed" || segment.Failure == nil || len(segment.Failure.Checks) != 1 {
		t.Fatalf("segment after commit status failure = %+v, want failed with one check", segment)
	}
	check := segment.Failure.Checks[0]
	if check.Check != "ci/status" || check.Source != "commit_status" || check.AppID != 0 ||
		check.RunID != nil || check.Job != nil || check.Conclusion != nil ||
		check.State == nil || *check.State != "failure" {
		t.Fatalf("commit status failure check = %+v, want ci/status commit_status failure without run or job", check)
	}
	if check.TargetURL == nil || *check.TargetURL != "https://ci.example.test/status/1" {
		t.Fatalf("commit status target_url = %v, want https://ci.example.test/status/1", check.TargetURL)
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id = ?", resp.SegmentID); got != 0 {
		t.Fatalf("runs for commit status failure segment = %d, want 0", got)
	}
	if got := branchInvariantsQueryInt(t, h,
		"SELECT COUNT(*) FROM failures WHERE segment_id = ? AND run_id IS NULL AND source = ?",
		resp.SegmentID, "commit_status"); got != 1 {
		t.Fatalf("commit status failure rows with null run_id = %d, want 1", got)
	}

	statusBefore := api.status("main")
	eventsBefore := api.events("main")
	status, body := api.retry(resp.SegmentID, "alice")
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "invalid-state")
	if !strings.Contains(strings.ToLower(problem.Title+" "+problem.Detail), "workflow run") {
		t.Fatalf("commit status retry problem = title %q detail %q, want no workflow run detail", problem.Title, problem.Detail)
	}
	problem.requireNoExtensions(t)
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if state := branchInvariantsSegmentState(t, h, resp.SegmentID); state != "failed" {
		t.Fatalf("segment state after refused retry = %q, want failed", state)
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM actions WHERE kind = ?", "rerun_failed_jobs"); got != 0 {
		t.Fatalf("rerun_failed_jobs actions after refused retry = %d, want 0", got)
	}
	if got := len(branchInvariantsEventsByType(eventsBefore.Events, "segment_retry_requested")); got != 0 {
		t.Fatalf("segment_retry_requested events before failed cancel = %d, want 0", got)
	}

	cancelResp := api.requireCancel(resp.SegmentID, "cancel failed status segment", "alice")
	if cancelResp.NextBase != base || !reflect.DeepEqual(cancelResp.VoidedSegments, []int64{resp.SegmentID}) {
		t.Fatalf("cancel failed segment response = %+v, want next_base %s voiding [%d]", cancelResp, base, resp.SegmentID)
	}
	h.WaitIdle()
	if state := branchInvariantsSegmentState(t, h, resp.SegmentID); state != "voided" {
		t.Fatalf("segment state after cancel = %q, want voided", state)
	}
	voidedEvent := branchInvariantsEventForSegment(t, api.events("main").Events, "segment_voided", resp.SegmentID)
	if got := branchInvariantsEventString(t, voidedEvent, "reason"); got != "cancelled" {
		t.Fatalf("failed segment cancel reason = %q, want cancelled", got)
	}
	if got := branchInvariantsEventString(t, voidedEvent, "reason_detail"); got != "cancel failed status segment" {
		t.Fatalf("failed segment cancel reason_detail = %q, want request reason", got)
	}
	if got := branchInvariantsEventString(t, voidedEvent, "by"); got != "alice" {
		t.Fatalf("failed segment cancel by = %q, want alice", got)
	}
	if got := branchInvariantsEventString(t, voidedEvent, "next_base"); got != base {
		t.Fatalf("failed segment cancel next_base = %q, want %q", got, base)
	}
}

// branchInvariantsPausedUrgent checks urgent submission during a manual pause returns invalid-state
// and leaves the pause and queue unchanged.
func branchInvariantsPausedUrgent(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t)
	base := baseStatus.TargetHead
	pauseResp := api.pause("main", "maintenance window", "ops")
	if pauseResp.State != "paused" || pauseResp.Reason != "maintenance window" {
		t.Fatalf("pause response = %+v, want paused with maintenance window", pauseResp)
	}
	statusBefore := api.status("main")
	if string(statusBefore.Paused) == "false" || !strings.Contains(string(statusBefore.Paused), "maintenance window") {
		t.Fatalf("paused status = %s, want pause object with reason", statusBefore.Paused)
	}
	branch := "train/main/inv-paused"
	head := git.commitFrom(branch, base, "urgent while paused")
	eventsBefore := api.events("main")
	if len(eventsBefore.Events) != 1 || eventsBefore.Events[0].Type != "target_paused" {
		t.Fatalf("events after pause = %+v, want only target_paused", eventsBefore.Events)
	}

	status, body := api.submit(branchInvariantsSubmitRequest{
		Target:      "main",
		Branch:      branch,
		Head:        head,
		Base:        base,
		Mode:        "urgent",
		Reason:      "urgent fix while paused",
		RequestedBy: "alice",
	})
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "invalid-state")
	if !strings.Contains(strings.ToLower(problem.Title+" "+problem.Detail), "paused") {
		t.Fatalf("paused urgent submit problem = title %q detail %q, want paused detail", problem.Title, problem.Detail)
	}
	problem.requireNoExtensions(t)
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM segments"); got != 0 {
		t.Fatalf("segments after paused urgent submit = %d, want 0", got)
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM targets WHERE target = ? AND paused = 1", "main"); got != 1 {
		t.Fatalf("paused targets after urgent submit = %d, want 1", got)
	}
}

// branchInvariantsBrokenRetry checks a normal failed segment with a rerunnable workflow run still
// rejects retry with invalid-state while the target is broken.
func branchInvariantsBrokenRetry(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t)
	base := baseStatus.TargetHead
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	branch := "train/main/inv-broken"
	head := git.commitFrom(branch, base, "broken target segment")
	resp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: base, RequestedBy: "alice",
	})
	if resp.SegmentID != 1 || resp.State != "accepted" || resp.Position != 1 {
		t.Fatalf("submit response = %+v, want segment 1 accepted position 1", resp)
	}
	api.sync("main")
	h.WaitIdle()
	segment := branchInvariantsFindSegment(t, api.status("main"), resp.SegmentID)
	if segment.State != "checking" || segment.CheckPR == nil {
		t.Fatalf("segment before check failure = %+v, want checking with check_pr", segment)
	}

	const suiteID int64 = 8101
	const runID int64 = 9101
	runURL := "https://github.example/example/project/actions/runs/9101"
	h.GitHub().SetWorkflowRuns(testkit.WorkflowRun{
		ID:           runID,
		Name:         "ci",
		Event:        "pull_request",
		Status:       "completed",
		Conclusion:   "failure",
		HeadSHA:      head,
		CheckSuiteID: suiteID,
		RunAttempt:   1,
		URL:          runURL,
		PullRequests: []int{*segment.CheckPR},
	})
	h.GitHub().SetJobs(runID, testkit.Job{
		ID:         9201,
		RunID:      runID,
		Name:       "unit",
		Status:     "completed",
		Conclusion: "failure",
		Labels:     []string{"ubuntu-latest"},
	})
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID:           7101,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "failure",
		CheckSuiteID: suiteID,
	})
	api.sync("main")
	segment = branchInvariantsFindSegment(t, api.status("main"), resp.SegmentID)
	if segment.State != "failed" || segment.Failure == nil || len(segment.Failure.Checks) != 1 {
		t.Fatalf("segment after check failure = %+v, want failed with one check", segment)
	}
	check := segment.Failure.Checks[0]
	if check.Check != "unit" || check.Source != "check_run" || check.RunID == nil || *check.RunID != runID {
		t.Fatalf("failure check = %+v, want unit check_run on run %d", check, runID)
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id = ? AND github_run_id = ?", resp.SegmentID, runID); got != 1 {
		t.Fatalf("runs for segment = %d, want run %d recorded", got, runID)
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM failures WHERE segment_id = ? AND run_id IS NOT NULL", resp.SegmentID); got == 0 {
		t.Fatal("failure rows have no run_id, retry would not distinguish broken target refusal")
	}

	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID:           7102,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "failure",
		CheckSuiteID: suiteID + 1,
	})
	api.sync("main")
	statusBefore := api.status("main")
	if statusBefore.Broken == nil {
		t.Fatalf("status after target check failure = %+v, want broken", statusBefore)
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM targets WHERE target = ? AND broken_at IS NOT NULL", "main"); got != 1 {
		t.Fatalf("broken target rows = %d, want 1", got)
	}
	eventsBefore := api.events("main")

	status, body := api.retry(resp.SegmentID, "alice")
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "invalid-state")
	if !strings.Contains(strings.ToLower(problem.Title+" "+problem.Detail), "broken") {
		t.Fatalf("broken target retry problem = title %q detail %q, want broken detail", problem.Title, problem.Detail)
	}
	problem.requireNoExtensions(t)
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if state := branchInvariantsSegmentState(t, h, resp.SegmentID); state != "failed" {
		t.Fatalf("segment state after refused retry = %q, want failed", state)
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM actions WHERE kind = ?", "rerun_failed_jobs"); got != 0 {
		t.Fatalf("rerun_failed_jobs actions after refused retry = %d, want 0", got)
	}
}

// branchInvariantsLandedCancel checks cancelling a landed segment returns invalid-state and leaves
// the landed row and target head unchanged.
func branchInvariantsLandedCancel(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t)
	base := baseStatus.TargetHead
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	h.GitHub().SetChecks(base, testkit.CheckRun{
		ID:           7300,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "success",
		CheckSuiteID: 8300,
	})
	branch := "train/main/inv-landed"
	head := git.commitFrom(branch, base, "landed segment")
	resp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: base, RequestedBy: "alice",
	})
	if resp.SegmentID != 1 || resp.State != "accepted" || resp.Position != 1 {
		t.Fatalf("submit response = %+v, want segment 1 accepted position 1", resp)
	}
	api.sync("main")
	h.WaitIdle()
	segment := branchInvariantsFindSegment(t, api.status("main"), resp.SegmentID)
	if segment.State != "checking" {
		t.Fatalf("segment before passing checks = %q, want checking", segment.State)
	}
	h.GitHub().SetChecks(head, testkit.CheckRun{
		ID:           7301,
		Name:         "unit",
		AppID:        1,
		Status:       "completed",
		Conclusion:   "success",
		CheckSuiteID: 8301,
	})
	api.sync("main")
	h.WaitIdle()
	if state := branchInvariantsSegmentState(t, h, resp.SegmentID); state != "landed" {
		t.Fatalf("segment state after passing checks = %q, want landed", state)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head {
		t.Fatalf("remote main head = %q (exists=%t), want %s", remote, ok, head)
	}
	statusBefore := api.status("main")
	if statusBefore.TargetHead != head || statusBefore.NextBase != head || len(statusBefore.Segments) != 0 {
		t.Fatalf("status after landing = %+v, want target_head and next_base %s with no open segments", statusBefore, head)
	}
	eventsBefore := api.events("main")

	status, body := api.cancel(resp.SegmentID, "cancel after landing", "alice")
	problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "invalid-state")
	if !strings.Contains(strings.ToLower(problem.Title+" "+problem.Detail), "landed") {
		t.Fatalf("landed cancel problem = title %q detail %q, want landed detail", problem.Title, problem.Detail)
	}
	problem.requireNoExtensions(t)
	branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
	branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	if state := branchInvariantsSegmentState(t, h, resp.SegmentID); state != "landed" {
		t.Fatalf("segment state after refused cancel = %q, want landed", state)
	}
	if remote, ok := h.Repo().RemoteHead("main"); !ok || remote != head {
		t.Fatalf("remote main head after refused cancel = %q (exists=%t), want %s", remote, ok, head)
	}
}

// branchInvariantsVoidedCancel checks cancelling an open segment cascades voided events with
// cancelled and superseded reasons, and cancelling either voided segment returns invalid-state.
func branchInvariantsVoidedCancel(t *testing.T) {
	h, api, git, baseStatus := branchInvariantsStart(t)
	base := baseStatus.TargetHead
	firstBranch := "train/main/inv-void-1"
	firstHead := git.commitFrom(firstBranch, base, "void first")
	secondBranch := "train/main/inv-void-2"
	secondHead := git.commitFrom(secondBranch, firstHead, "void second")
	firstResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: firstBranch, Head: firstHead, Base: base, RequestedBy: "alice",
	})
	if firstResp.SegmentID != 1 || firstResp.State != "accepted" || firstResp.Position != 1 {
		t.Fatalf("first submit response = %+v, want segment 1 accepted position 1", firstResp)
	}
	secondResp := api.requireSubmit(branchInvariantsSubmitRequest{
		Target: "main", Branch: secondBranch, Head: secondHead, Base: firstHead, RequestedBy: "bob",
	})
	if secondResp.SegmentID != 2 || secondResp.State != "accepted" || secondResp.Position != 2 {
		t.Fatalf("second submit response = %+v, want segment 2 accepted position 2", secondResp)
	}

	cancelResp := api.requireCancel(firstResp.SegmentID, "withdraw", "alice")
	if cancelResp.NextBase != base || !reflect.DeepEqual(cancelResp.VoidedSegments, []int64{1, 2}) {
		t.Fatalf("cancel response = %+v, want next_base %s voiding [1 2]", cancelResp, base)
	}
	events := api.events("main")
	if len(events.Events) != 4 {
		t.Fatalf("events after cancel cascade = %d, want 4", len(events.Events))
	}
	voided := branchInvariantsEventsByType(events.Events, "segment_voided")
	if len(voided) != 2 {
		t.Fatalf("segment_voided events = %d, want 2", len(voided))
	}
	wantBranches := []string{firstBranch, secondBranch}
	wantHeads := []string{firstHead, secondHead}
	wantReasons := []string{"cancelled", "superseded"}
	for i, event := range voided {
		id := int64(i + 1)
		if event.SegmentID == nil || *event.SegmentID != id {
			t.Fatalf("voided event %d segment_id = %v, want %d", i, event.SegmentID, id)
		}
		if event.Target != "main" {
			t.Fatalf("voided event segment %d target = %q, want main", id, event.Target)
		}
		if got := branchInvariantsEventString(t, event, "reason"); got != wantReasons[i] {
			t.Fatalf("segment %d void reason = %q, want %q", id, got, wantReasons[i])
		}
		if got := branchInvariantsEventString(t, event, "next_base"); got != base {
			t.Fatalf("segment %d void next_base = %q, want common next_base %q", id, got, base)
		}
		if got := branchInvariantsEventString(t, event, "reason_detail"); got != "withdraw" {
			t.Fatalf("segment %d void reason_detail = %q, want withdraw", id, got)
		}
		if got := branchInvariantsEventString(t, event, "by"); got != "alice" {
			t.Fatalf("segment %d void by = %q, want alice", id, got)
		}
		if got := branchInvariantsEventString(t, event, "branch"); got != wantBranches[i] {
			t.Fatalf("segment %d void branch = %q, want %q", id, got, wantBranches[i])
		}
		if got := branchInvariantsEventString(t, event, "head"); got != wantHeads[i] {
			t.Fatalf("segment %d void head = %q, want %q", id, got, wantHeads[i])
		}
		if state, ended := branchInvariantsSegmentEnded(t, h, id); state != "voided" || !ended {
			t.Fatalf("segment %d row state=%q ended=%t, want voided and ended", id, state, ended)
		}
	}

	statusBefore := api.status("main")
	eventsBefore := events
	for _, id := range []int64{firstResp.SegmentID, secondResp.SegmentID} {
		status, body := api.cancel(id, "cancel again", "alice")
		problem := branchInvariantsRequireProblem(t, status, body, http.StatusConflict, "invalid-state")
		if !strings.Contains(strings.ToLower(problem.Title+" "+problem.Detail), "voided") {
			t.Fatalf("voided cancel problem for segment %d = title %q detail %q, want voided detail", id, problem.Title, problem.Detail)
		}
		problem.requireNoExtensions(t)
		branchInvariantsRequireStatusUnchanged(t, statusBefore, api.status("main"))
		branchInvariantsRequireEventsUnchanged(t, eventsBefore, api.events("main"))
	}
	if got := branchInvariantsQueryInt(t, h, "SELECT COUNT(*) FROM segments WHERE state = 'voided' AND ended IS NOT NULL"); got != 2 {
		t.Fatalf("voided ended segments = %d, want 2", got)
	}
}

func branchInvariantsStart(t *testing.T, extra ...testkit.Option) (*testkit.Harness, *branchInvariantsAPI, *branchInvariantsGit, branchInvariantsStatus) {
	t.Helper()
	options := []testkit.Option{
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(branchInvariantsHarnessTimeout),
		testkit.WithConfigOverride("train.poll-interval", branchInvariantsPollInterval),
	}
	options = append(options, extra...)
	h := testkit.NewHarness(t, options...)
	h.Start()
	api := branchInvariantsNewAPI(t, h)
	status := api.status("main")
	if status.TargetHead == "" || status.NextBase != status.TargetHead {
		t.Fatalf("initial main status = %+v, want target_head and next_base set", status)
	}
	if head := h.Repo().Head("main"); status.TargetHead != head {
		t.Fatalf("initial target_head = %q, want main head %q", status.TargetHead, head)
	}
	git := branchInvariantsNewGit(t, h)
	return h, api, git, status
}

type branchInvariantsAPI struct {
	t      *testing.T
	base   string
	client *http.Client
}

func branchInvariantsNewAPI(t *testing.T, h *testkit.Harness) *branchInvariantsAPI {
	t.Helper()
	transport := &http.Transport{Proxy: nil}
	t.Cleanup(transport.CloseIdleConnections)
	return &branchInvariantsAPI{
		t:      t,
		base:   h.BaseURL(),
		client: &http.Client{Timeout: branchInvariantsHTTPTimeout, Transport: transport},
	}
}

func branchInvariantsTargetPath(target string) string {
	return strings.ReplaceAll(target, "/", "~")
}

func (a *branchInvariantsAPI) do(method, path string, body any) (int, []byte) {
	a.t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			a.t.Fatalf("testkit: encoding %s %s body: %v", method, path, err)
		}
		reader = bytes.NewReader(data)
	}
	request, err := http.NewRequest(method, a.base+path, reader)
	if err != nil {
		a.t.Fatalf("testkit: building %s %s: %v", method, path, err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := a.client.Do(request)
	if err != nil {
		a.t.Fatalf("testkit: %s %s: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		a.t.Fatalf("testkit: reading %s %s response: %v", method, path, err)
	}
	return response.StatusCode, data
}

func (a *branchInvariantsAPI) submit(request branchInvariantsSubmitRequest) (int, []byte) {
	a.t.Helper()
	return a.do(http.MethodPost, "/api/v1/trains/submit", request)
}

func (a *branchInvariantsAPI) requireSubmit(request branchInvariantsSubmitRequest) branchInvariantsSubmitResponse {
	a.t.Helper()
	status, body := a.submit(request)
	if status != http.StatusOK {
		a.t.Fatalf("train.submit = %d body=%s, want 200", status, body)
	}
	return branchInvariantsDecode[branchInvariantsSubmitResponse](a.t, body)
}

func (a *branchInvariantsAPI) cancel(id int64, reason, requestedBy string) (int, []byte) {
	a.t.Helper()
	return a.do(http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/cancel", id), map[string]string{
		"reason":       reason,
		"requested_by": requestedBy,
	})
}

func (a *branchInvariantsAPI) requireCancel(id int64, reason, requestedBy string) branchInvariantsCancelResponse {
	a.t.Helper()
	status, body := a.cancel(id, reason, requestedBy)
	if status != http.StatusOK {
		a.t.Fatalf("train.cancel(%d) = %d body=%s, want 200", id, status, body)
	}
	return branchInvariantsDecode[branchInvariantsCancelResponse](a.t, body)
}

func (a *branchInvariantsAPI) retry(id int64, requestedBy string) (int, []byte) {
	a.t.Helper()
	return a.do(http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/retry", id), map[string]string{
		"requested_by": requestedBy,
	})
}

func (a *branchInvariantsAPI) pause(target, reason, requestedBy string) branchInvariantsPauseResponse {
	a.t.Helper()
	status, body := a.do(http.MethodPost, "/api/v1/trains/"+branchInvariantsTargetPath(target)+"/pause", map[string]string{
		"reason":       reason,
		"requested_by": requestedBy,
	})
	if status != http.StatusOK {
		a.t.Fatalf("train.pause(%s) = %d body=%s, want 200", target, status, body)
	}
	return branchInvariantsDecode[branchInvariantsPauseResponse](a.t, body)
}

func (a *branchInvariantsAPI) sync(target string) {
	a.t.Helper()
	status, body := a.do(http.MethodPost, "/api/v1/trains/"+branchInvariantsTargetPath(target)+"/sync", nil)
	if status != http.StatusOK {
		a.t.Fatalf("train.sync(%s) = %d body=%s, want 200", target, status, body)
	}
}

func (a *branchInvariantsAPI) status(target string) branchInvariantsStatus {
	a.t.Helper()
	status, body := a.do(http.MethodGet, "/api/v1/trains/"+branchInvariantsTargetPath(target)+"/status", nil)
	if status != http.StatusOK {
		a.t.Fatalf("train.status(%s) = %d body=%s, want 200", target, status, body)
	}
	return branchInvariantsDecode[branchInvariantsStatus](a.t, body)
}

func (a *branchInvariantsAPI) events(target string) branchInvariantsEventsPage {
	a.t.Helper()
	status, body := a.do(http.MethodGet, "/api/v1/trains/"+branchInvariantsTargetPath(target)+"/events?since=0", nil)
	if status != http.StatusOK {
		a.t.Fatalf("train.events(%s) = %d body=%s, want 200", target, status, body)
	}
	return branchInvariantsDecode[branchInvariantsEventsPage](a.t, body)
}

type branchInvariantsSubmitRequest struct {
	Target      string `json:"target"`
	Branch      string `json:"branch"`
	Head        string `json:"head"`
	Base        string `json:"base"`
	Tag         string `json:"tag,omitempty"`
	RequestedBy string `json:"requested_by"`
	Mode        string `json:"mode,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

type branchInvariantsSubmitResponse struct {
	SegmentID      int64   `json:"segment_id"`
	State          string  `json:"state"`
	Position       int     `json:"position"`
	VoidedSegments []int64 `json:"voided_segments"`
	Cursor         int64   `json:"cursor"`
}

type branchInvariantsCancelResponse struct {
	VoidedSegments []int64 `json:"voided_segments"`
	NextBase       string  `json:"next_base"`
	Cursor         int64   `json:"cursor"`
}

type branchInvariantsPauseResponse struct {
	State  string `json:"state"`
	Reason string `json:"reason"`
}

type branchInvariantsStatus struct {
	Target     string                    `json:"target"`
	TargetHead string                    `json:"target_head"`
	NextBase   string                    `json:"next_base"`
	Segments   []branchInvariantsSegment `json:"segments"`
	Resources  json.RawMessage           `json:"resources"`
	Broken     *branchInvariantsBreakage `json:"broken"`
	Paused     json.RawMessage           `json:"paused"`
	ObservedAt time.Time                 `json:"observed_at"`
	Cursor     int64                     `json:"cursor"`
}

type branchInvariantsSegment struct {
	SegmentID     int64                    `json:"segment_id"`
	Kind          string                   `json:"kind"`
	Branch        string                   `json:"branch"`
	Base          string                   `json:"base"`
	Head          string                   `json:"head"`
	State         string                   `json:"state"`
	CheckPR       *int                     `json:"check_pr"`
	Tag           string                   `json:"tag"`
	RequestedBy   string                   `json:"requested_by"`
	AcceptedAt    time.Time                `json:"accepted_at"`
	BlockedBy     string                   `json:"blocked_by"`
	BlockedDetail *string                  `json:"blocked_detail"`
	Failure       *branchInvariantsFailure `json:"failure"`
}

type branchInvariantsFailure struct {
	Checks   []branchInvariantsFailureCheck `json:"checks"`
	Attempts int                            `json:"attempts"`
}

type branchInvariantsFailureCheck struct {
	Check      string   `json:"check"`
	AppID      int64    `json:"app_id"`
	Source     string   `json:"source"`
	RunID      *int64   `json:"run_id"`
	Job        *string  `json:"job"`
	Tests      []string `json:"tests"`
	Conclusion *string  `json:"conclusion"`
	State      *string  `json:"state"`
	LogURL     *string  `json:"log_url"`
	TargetURL  *string  `json:"target_url"`
}

type branchInvariantsBreakage struct {
	Since      time.Time                      `json:"since"`
	Failing    []branchInvariantsFailureCheck `json:"failing"`
	LastPassed string                         `json:"last_passed"`
}

type branchInvariantsEventsPage struct {
	Events     []testkit.Event `json:"events"`
	NextCursor int64           `json:"next_cursor"`
	HasMore    bool            `json:"has_more"`
}

type branchInvariantsProblem struct {
	Type       string
	Title      string
	Detail     string
	Status     int
	Extensions map[string]any
}

func branchInvariantsDecode[T any](t *testing.T, body []byte) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(body, &value); err != nil {
		t.Fatalf("testkit: decoding response %q: %v", body, err)
	}
	return value
}

func branchInvariantsRequireProblem(t *testing.T, httpStatus int, body []byte, wantStatus int, wantCode string) *branchInvariantsProblem {
	t.Helper()
	if httpStatus != wantStatus {
		t.Fatalf("problem HTTP status = %d body=%s, want %d", httpStatus, body, wantStatus)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var raw map[string]any
	if err := decoder.Decode(&raw); err != nil {
		t.Fatalf("decoding problem body %q: %v", body, err)
	}
	wantType := "urn:merge-train:" + wantCode
	typ, _ := raw["type"].(string)
	if typ != wantType {
		t.Fatalf("problem type = %q body=%s, want %q", typ, body, wantType)
	}
	status, ok := branchInvariantsInt64Value(raw["status"])
	if !ok || status != int64(wantStatus) {
		t.Fatalf("problem status = %v body=%s, want %d", raw["status"], body, wantStatus)
	}
	title, _ := raw["title"].(string)
	if title == "" {
		t.Fatalf("problem title is empty: %s", body)
	}
	detail, _ := raw["detail"].(string)
	extensions := make(map[string]any)
	for key, value := range raw {
		switch key {
		case "type", "title", "status", "detail", "instance":
			continue
		default:
			extensions[key] = value
		}
	}
	return &branchInvariantsProblem{
		Type:       typ,
		Title:      title,
		Detail:     detail,
		Status:     int(status),
		Extensions: extensions,
	}
}

func (p *branchInvariantsProblem) requireString(t *testing.T, key, want string) {
	t.Helper()
	value, ok := p.Extensions[key]
	if !ok {
		t.Fatalf("problem %s missing extension %q; extensions=%v", p.Type, key, p.Extensions)
	}
	got, ok := value.(string)
	if !ok || got != want {
		t.Fatalf("problem extension %q = %v, want %q", key, value, want)
	}
}

func (p *branchInvariantsProblem) requireInt(t *testing.T, key string, want int64) {
	t.Helper()
	value, ok := p.Extensions[key]
	if !ok {
		t.Fatalf("problem %s missing extension %q; extensions=%v", p.Type, key, p.Extensions)
	}
	got, ok := branchInvariantsInt64Value(value)
	if !ok || got != want {
		t.Fatalf("problem extension %q = %v, want %d", key, value, want)
	}
}

func (p *branchInvariantsProblem) requireStrings(t *testing.T, key string, want []string) {
	t.Helper()
	value, ok := p.Extensions[key]
	if !ok {
		t.Fatalf("problem %s missing extension %q; extensions=%v", p.Type, key, p.Extensions)
	}
	items, ok := value.([]any)
	if !ok {
		t.Fatalf("problem extension %q = %T %v, want string array", key, value, value)
	}
	got := make([]string, 0, len(items))
	for _, item := range items {
		text, ok := item.(string)
		if !ok {
			t.Fatalf("problem extension %q contains %T %v, want string", key, item, item)
		}
		got = append(got, text)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("problem extension %q = %v, want %v", key, got, want)
	}
}

func (p *branchInvariantsProblem) requireAbsent(t *testing.T, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if value, ok := p.Extensions[key]; ok {
			t.Fatalf("problem %s unexpectedly has extension %q=%v", p.Type, key, value)
		}
	}
}

func (p *branchInvariantsProblem) requireNoExtensions(t *testing.T) {
	t.Helper()
	if len(p.Extensions) != 0 {
		t.Fatalf("problem %s extensions = %v, want none", p.Type, p.Extensions)
	}
}

func branchInvariantsInt64Value(value any) (int64, bool) {
	switch typed := value.(type) {
	case json.Number:
		number, err := typed.Int64()
		return number, err == nil
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) || typed != math.Trunc(typed) {
			return 0, false
		}
		return int64(typed), true
	case int:
		return int64(typed), true
	case int64:
		return typed, true
	default:
		return 0, false
	}
}

func branchInvariantsFindSegment(t *testing.T, status branchInvariantsStatus, id int64) branchInvariantsSegment {
	t.Helper()
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment
		}
	}
	t.Fatalf("segment %d not found in status %+v", id, status)
	return branchInvariantsSegment{}
}

func branchInvariantsSegmentIDs(status branchInvariantsStatus) []int64 {
	ids := make([]int64, 0, len(status.Segments))
	for _, segment := range status.Segments {
		ids = append(ids, segment.SegmentID)
	}
	return ids
}

func branchInvariantsRequireStatusUnchanged(t *testing.T, before, after branchInvariantsStatus) {
	t.Helper()
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("status changed:\nbefore=%+v\nafter=%+v", before, after)
	}
}

func branchInvariantsRequireEventsUnchanged(t *testing.T, before, after branchInvariantsEventsPage) {
	t.Helper()
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("events changed:\nbefore=%+v\nafter=%+v", before, after)
	}
}

func branchInvariantsEventsByType(events []testkit.Event, eventType string) []testkit.Event {
	matched := make([]testkit.Event, 0)
	for _, event := range events {
		if event.Type == eventType {
			matched = append(matched, event)
		}
	}
	return matched
}

func branchInvariantsEventForSegment(t *testing.T, events []testkit.Event, eventType string, segmentID int64) testkit.Event {
	t.Helper()
	matched := make([]testkit.Event, 0, 1)
	for _, event := range events {
		if event.Type == eventType && event.SegmentID != nil && *event.SegmentID == segmentID {
			matched = append(matched, event)
		}
	}
	if len(matched) != 1 {
		t.Fatalf("events of type %q for segment %d = %d, want 1; all=%+v", eventType, segmentID, len(matched), events)
	}
	return matched[0]
}

func branchInvariantsEventString(t *testing.T, event testkit.Event, key string) string {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %d type %s missing field %q: %v", event.ID, event.Type, key, event.Fields)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("event %d field %q = %T %v, want string", event.ID, key, value, value)
	}
	return text
}

func branchInvariantsEventInt64Slice(t *testing.T, event testkit.Event, key string) []int64 {
	t.Helper()
	value, ok := event.Fields[key]
	if !ok {
		t.Fatalf("event %d type %s missing field %q: %v", event.ID, event.Type, key, event.Fields)
	}
	items, ok := value.([]any)
	if !ok {
		t.Fatalf("event %d field %q = %T %v, want array", event.ID, key, value, value)
	}
	out := make([]int64, 0, len(items))
	for _, item := range items {
		number, ok := branchInvariantsInt64Value(item)
		if !ok {
			t.Fatalf("event %d field %q contains %T %v, want integer", event.ID, key, item, item)
		}
		out = append(out, number)
	}
	return out
}

func branchInvariantsQueryInt(t *testing.T, h *testkit.Harness, query string, args ...any) int64 {
	t.Helper()
	var count int64
	if err := h.ReadOnlyDB().QueryRow(query, args...).Scan(&count); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return count
}

func branchInvariantsSegmentState(t *testing.T, h *testkit.Harness, id int64) string {
	t.Helper()
	state, _ := branchInvariantsSegmentEnded(t, h, id)
	return state
}

func branchInvariantsSegmentEnded(t *testing.T, h *testkit.Harness, id int64) (string, bool) {
	t.Helper()
	var state string
	var ended int
	if err := h.ReadOnlyDB().QueryRow("SELECT state, ended IS NOT NULL FROM segments WHERE id = ?", id).Scan(&state, &ended); err != nil {
		t.Fatalf("reading segment %d row: %v", id, err)
	}
	return state, ended != 0
}

type branchInvariantsGit struct {
	t  *testing.T
	wt *testkit.Worktree
}

func branchInvariantsNewGit(t *testing.T, h *testkit.Harness) *branchInvariantsGit {
	t.Helper()
	return &branchInvariantsGit{t: t, wt: h.Repo().Worktree("branch-invariants")}
}

func (g *branchInvariantsGit) commitFrom(branch, base, content string) string {
	g.t.Helper()
	g.wt.ResetBranch(branch, base)
	head := g.wt.Commit(branch, map[string]string{
		"branch-invariants/" + branchInvariantsFileKey(branch) + ".txt": content + "\n",
	})
	g.wt.Push(branch)
	return head
}

func (g *branchInvariantsGit) mergeBranch(into, from, base string) string {
	g.t.Helper()
	g.commitFrom(from, base, "merge side change")
	g.commitFrom(into, base, "merge main change")
	head := g.wt.Merge(from, into)
	g.wt.Push(into)
	return head
}

func branchInvariantsFileKey(branch string) string {
	return strings.NewReplacer("/", "_", "~", "_").Replace(branch)
}
