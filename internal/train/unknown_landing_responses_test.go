package train

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
)

type urgentUnknownEnv struct {
	env          *landingTestEnv
	actor        *targetActor
	seg          segmentRow
	base         string
	segHead      string
	urgentHead   string
	urgentBranch string
	entered      chan struct{}
	release      chan struct{}
	releaseOnce  sync.Once
}

func newUrgentUnknownEnv(t *testing.T) *urgentUnknownEnv {
	t.Helper()
	repo := newTestGitRepo(t)
	base := repo.Commit("main", map[string]string{"a.txt": "a\n"})
	repo.MustRun("checkout", "-b", "train/main/seg")
	segHead := repo.Commit("seg", map[string]string{"seg.txt": "seg\n"})
	repo.MustRun("checkout", "-b", "train/main/urgent")
	urgentHead := repo.Commit("urgent", map[string]string{"urgent.txt": "urgent\n"})
	repo.CheckoutBranch("main")

	env := newLandingTestEnv(t, nil)
	env.svc.repoRoot = repo.Dir()
	env.gh.setBranch("main", base)
	env.seedTarget(t, "main", base, func(row *targetRow) { row.NextBase = segHead })
	seg := env.seedSegment(t, "main", "train/main/seg", base, segHead, "passed", "segment", nil, env.now)
	env.gh.setBranch("train/main/urgent", urgentHead)
	actor := env.actor(t, "main")

	u := &urgentUnknownEnv{
		env:          env,
		actor:        actor,
		seg:          seg,
		base:         base,
		segHead:      segHead,
		urgentHead:   urgentHead,
		urgentBranch: "train/main/urgent",
		entered:      make(chan struct{}),
		release:      make(chan struct{}),
	}
	var enterOnce sync.Once
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		env.gh.setBranch("main", segHead)
		enterOnce.Do(func() { close(u.entered) })
		<-u.release
		return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
	})
	return u
}

func (u *urgentUnknownEnv) releasePush() {
	u.releaseOnce.Do(func() { close(u.release) })
}

func (u *urgentUnknownEnv) startBlockedPush(t *testing.T) chan error {
	t.Helper()
	tickDone := make(chan error, 1)
	go func() { tickDone <- u.env.svc.TickNow(context.Background(), "main") }()
	select {
	case <-u.entered:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for UpdateRef to start")
	}
	return tickDone
}

func TestUnknownLandingUrgentSubmitResponses(t *testing.T) {
	t.Run("insertion after unknown landing returns 409 without voiding", func(t *testing.T) {
		u := newUrgentUnknownEnv(t)
		defer u.releasePush()
		tickDone := u.startBlockedPush(t)

		type submitResult struct {
			resp SubmitResponse
			err  error
		}
		done := make(chan submitResult, 1)
		go func() {
			resp, err := u.env.svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: u.urgentBranch, Head: u.urgentHead, Base: u.base,
				RequestedBy: "tester", Mode: "urgent", Reason: "hotfix",
			})
			done <- submitResult{resp: resp, err: err}
		}()
		var result submitResult
		select {
		case result = <-done:
		case <-time.After(testHangTimeout):
			t.Fatal("timed out waiting for queued urgent submit")
		}
		requireUrgentLandingUnknownProblem(t, result.err, u.seg.ID)
		u.releasePush()
		select {
		case err := <-tickDone:
			if err != nil {
				t.Fatalf("TickNow: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("timed out waiting for TickNow")
		}
		open, err := u.env.st.openSegments(u.env.db, u.env.repo, "main")
		if err != nil {
			t.Fatalf("listing open segments: %v", err)
		}
		if len(open) != 1 || open[0].ID != u.seg.ID {
			t.Errorf("open segments = %+v, want only the unknown landing segment", open)
		}
		if got := u.env.loadSegment(t, u.seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("unknown landing segment = state %q ended %v, want passed", got.State, got.Ended)
		}
		if events := u.env.events(t, "main"); len(events) != 0 {
			t.Errorf("events = %+v, want none", events)
		}
	})

	t.Run("insertion at unknown segment head is accepted and idempotent", func(t *testing.T) {
		u := newUrgentUnknownEnv(t)
		defer u.releasePush()
		tickDone := u.startBlockedPush(t)
		req := SubmitRequest{
			Target: "main", Branch: u.urgentBranch, Head: u.urgentHead, Base: u.segHead,
			RequestedBy: "tester", Mode: "urgent", Reason: "hotfix",
		}

		type submitResult struct {
			resp SubmitResponse
			err  error
		}
		done := make(chan submitResult, 1)
		go func() {
			resp, err := u.env.svc.Submit(context.Background(), req)
			done <- submitResult{resp: resp, err: err}
		}()
		var result submitResult
		select {
		case result = <-done:
		case <-time.After(testHangTimeout):
			u.releasePush()
			t.Fatal("timed out waiting for urgent submit")
		}
		u.releasePush()
		if result.err != nil {
			t.Fatalf("urgent submit: %v", result.err)
		}
		if result.resp.SegmentID <= 0 || result.resp.State != "accepted" {
			t.Fatalf("urgent submit response = %+v, want accepted", result.resp)
		}
		select {
		case err := <-tickDone:
			if err != nil {
				t.Fatalf("TickNow: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("timed out waiting for TickNow")
		}
		firstID := result.resp.SegmentID
		got := u.env.loadSegment(t, firstID)
		if got.Ended != nil || (got.State != "accepted" && got.State != "checking") {
			t.Fatalf("urgent segment state = %q ended %v, want open accepted or checking", got.State, got.Ended)
		}
		if got := u.env.loadSegment(t, u.seg.ID); got.State != "passed" || got.Ended != nil {
			t.Errorf("unknown landing segment = state %q ended %v, want passed", got.State, got.Ended)
		}
		if pending := pendingLandActions(t, u.env); len(pending) != 1 {
			t.Errorf("pending land actions = %+v, want one", pending)
		}
		countAccepted := func(events []Event) int {
			count := 0
			for _, event := range events {
				if event.Type == "segment_voided" {
					t.Errorf("unexpected segment_voided event: %+v", event)
				}
				if event.Type == "segment_accepted" && event.SegmentID == firstID {
					count++
				}
			}
			return count
		}
		if count := countAccepted(u.env.events(t, "main")); count != 1 {
			t.Fatalf("segment_accepted events for %d = %d, want 1; events = %+v", firstID, count, u.env.events(t, "main"))
		}

		replay, err := u.env.svc.Submit(context.Background(), req)
		if err != nil {
			t.Fatalf("idempotent urgent submit: %v", err)
		}
		if replay.SegmentID != firstID || len(replay.VoidedSegments) != 0 {
			t.Errorf("idempotent response = %+v, want original segment %d", replay, firstID)
		}
		if count := countAccepted(u.env.events(t, "main")); count != 1 {
			t.Errorf("segment_accepted events after idempotent submit = %d, want 1; events = %+v", count, u.env.events(t, "main"))
		}
	})
}

func TestUnknownLandingCancelLaterSegmentSucceeds(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-2" })
	seg1 := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now.Add(-30*time.Second))
	seg2 := env.seedSegment(t, "main", "train/main/2", "head-1", "head-2", "passed", "segment", nil, env.now.Add(-20*time.Second))
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
	})
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	if pending := pendingLandActions(t, env); len(pending) != 1 {
		t.Fatalf("pending land actions = %+v, want one", pending)
	}

	resp, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg2.ID, Reason: "drop later", RequestedBy: "tester"})
	if err != nil {
		t.Fatalf("Cancel later segment: %v", err)
	}
	if len(resp.VoidedSegments) != 1 || resp.VoidedSegments[0] != seg2.ID {
		t.Errorf("voided segments = %v, want [%d]", resp.VoidedSegments, seg2.ID)
	}
	if resp.NextBase != seg1.Head {
		t.Errorf("next_base = %q, want unknown segment head %q", resp.NextBase, seg1.Head)
	}
	if got := env.loadSegment(t, seg1.ID); got.State != "passed" || got.Ended != nil {
		t.Errorf("unknown landing segment = state %q ended %v, want passed", got.State, got.Ended)
	}
	if got := env.loadSegment(t, seg2.ID); got.State != "voided" || got.Ended == nil {
		t.Errorf("later segment = state %q ended %v, want voided", got.State, got.Ended)
	}
	if pending := pendingLandActions(t, env); len(pending) != 1 {
		t.Errorf("pending land actions after later cancel = %+v, want one", pending)
	}
}

func TestPauseReportsUnknownLandingSegmentID(t *testing.T) {
	env := newLandingTestEnv(t, nil)
	env.gh.setBranch("main", "base-0")
	env.seedTarget(t, "main", "base-0", func(row *targetRow) { row.NextBase = "head-1" })
	seg := env.seedSegment(t, "main", "train/main/1", "base-0", "head-1", "passed", "segment", nil, env.now)
	env.gh.setUpdateRefFn(func(ctx context.Context, branch, sha string) error {
		return &github.Error{Kind: github.GitHub, Status: 502, Message: "bad gateway", MayHaveSucceeded: true}
	})
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))

	pauseReq := PauseRequest{Target: "main", Reason: "maintenance", RequestedBy: "ops"}
	first, err := env.svc.Pause(context.Background(), pauseReq)
	if err != nil {
		t.Fatalf("first Pause: %v", err)
	}
	if first.State != "paused" || first.LandingSegmentID != seg.ID {
		t.Errorf("first pause response = %+v, want landing_segment_id %d", first, seg.ID)
	}
	repeated, err := env.svc.Pause(context.Background(), pauseReq)
	if err != nil {
		t.Fatalf("second Pause while unknown: %v", err)
	}
	if repeated.LandingSegmentID != seg.ID {
		t.Errorf("repeated pause response = %+v, want landing_segment_id %d", repeated, seg.ID)
	}
	if events := env.events(t, "main"); len(events) != 1 || events[0].Type != "target_paused" {
		t.Fatalf("events after repeated pause = %+v, want one target_paused", events)
	}

	env.gh.setBranch("main", seg.Head)
	requireTickNoError(t, env.svc.TickNow(context.Background(), "main"))
	env.waitIdle(t)
	if got := env.loadSegment(t, seg.ID); got.State != "landed" || got.Ended == nil {
		t.Fatalf("segment after verification = state %q ended %v, want landed", got.State, got.Ended)
	}
	resolved, err := env.svc.Pause(context.Background(), pauseReq)
	if err != nil {
		t.Fatalf("Pause after resolution: %v", err)
	}
	if resolved.LandingSegmentID != 0 {
		t.Errorf("resolved pause response = %+v, want landing_segment_id absent", resolved)
	}
	events := env.events(t, "main")
	if len(events) != 2 || events[0].Type != "target_paused" || events[1].Type != "segment_landed" {
		t.Fatalf("events = %+v, want target_paused then segment_landed", events)
	}
	paused := 0
	for _, event := range events {
		if event.Type == "target_paused" {
			paused++
		}
	}
	if paused != 1 {
		t.Errorf("target_paused events = %d, want one", paused)
	}
}
