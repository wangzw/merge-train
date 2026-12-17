package train

import (
	"context"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

type submitAsyncOutcome struct {
	resp SubmitResponse
	err  error
}

func blockActorTask(t *testing.T, actor *targetActor) func() {
	t.Helper()
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	go func() {
		_ = actor.run(context.Background(), func() error {
			close(started)
			<-release
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("blocking actor task did not start")
	}
	return unblock
}

func blockBranchHead(t *testing.T, gh *fakeGitHub, branch, head string) (chan struct{}, func()) {
	t.Helper()
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	gh.setBranchHook(func(ctx context.Context, name string) (string, error, bool) {
		if name != branch {
			return "", nil, false
		}
		enterOnce.Do(func() {
			close(entered)
			<-release
		})
		return head, nil, true
	})
	return entered, unblock
}

func awaitSubmit(t *testing.T, ch <-chan submitAsyncOutcome, what string) submitAsyncOutcome {
	t.Helper()
	select {
	case outcome := <-ch:
		return outcome
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not finish within 10s", what)
		return submitAsyncOutcome{}
	}
}

func TestSubmitPauseDoesNotWaitForBlockedBranchHead(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/seg"
	head := fixture.CommitBranch(fixture.base, branch, "seg")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	entered, release := blockBranchHead(t, gh, branch, head)

	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		release()
		t.Fatal("submit did not reach blocked branch head read")
	}

	pauseStart := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	pauseResp, pauseErr := svc.Pause(ctx, PauseRequest{Target: "main", RequestedBy: "ops", Reason: "maintenance"})
	cancel()
	elapsed := time.Since(pauseStart)
	if pauseErr != nil {
		release()
		t.Fatalf("Pause while submit BranchHead was blocked returned %v after %s, want success within 2s", pauseErr, elapsed)
	}
	if elapsed >= 2*time.Second {
		release()
		t.Fatalf("Pause while submit BranchHead was blocked took %s, want under 2s", elapsed)
	}
	if pauseResp.State != "paused" {
		release()
		t.Fatalf("Pause response state = %q, want paused", pauseResp.State)
	}
	release()
	outcome := awaitSubmit(t, results, "submit after branch head release")
	perr := submitCheckProblem(t, outcome.err, http.StatusConflict, "invalid-state")
	if perr.Title != "target is paused" {
		t.Errorf("submit problem title = %q, want %q", perr.Title, "target is paused")
	}
	row, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("loading target after rejected submit: found=%v err=%v", found, err)
	}
	if !row.Paused || row.PausedReason != "maintenance" {
		t.Errorf("target after rejected submit = paused %v reason %q, want paused with maintenance", row.Paused, row.PausedReason)
	}
	if count := submitTestCount(t, db, "segments"); count != 0 {
		t.Errorf("segments = %d, want 0", count)
	}
	for _, event := range submitStoredEvents(t, db, svc.repoKey(), "main") {
		if event.Type == "segment_accepted" {
			t.Errorf("rejected submit stored segment_accepted event: %+v", event)
		}
	}
}

type blockedSubmitFetchEnv struct {
	fixture      *submitGitFixture
	project      string
	branch       string
	head         string
	gh           *fakeGitHub
	svc          *Service
	db           *gorm.DB
	clk          *testClock
	stateDir     string
	releasePath  string
	releaseOnce  sync.Once
	requestValue SubmitRequest
}

func newBlockedSubmitFetchEnv(t *testing.T, branch string) *blockedSubmitFetchEnv {
	t.Helper()
	fixture := newSubmitGitFixture(t)
	project := fixture.CloneProject()
	head := fixture.CommitBranch(fixture.base, branch, "head")
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, clk := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	stateDir := t.TempDir()
	script, releasePath := installFetchBlockScript(t, stateDir)
	submitRunGit(t, project, "config", "remote.origin.uploadpack", script)
	env := &blockedSubmitFetchEnv{
		fixture: fixture, project: project, branch: branch, head: head,
		gh: gh, svc: svc, db: db, clk: clk, stateDir: stateDir, releasePath: releasePath,
		requestValue: SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
		},
	}
	t.Cleanup(env.unblock)
	return env
}

func (e *blockedSubmitFetchEnv) unblock() {
	e.releaseOnce.Do(func() {
		_ = os.WriteFile(e.releasePath, nil, 0o644)
	})
}

func TestSubmitPauseDoesNotWaitForBlockedFetch(t *testing.T) {
	env := newBlockedSubmitFetchEnv(t, "train/main/seg")
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := env.svc.Submit(context.Background(), env.requestValue)
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	if !waitForFetchStarts(t, env.stateDir, 1, 2*time.Second) {
		env.unblock()
		t.Fatal("submit did not start a blocked fetch")
	}

	pauseStart := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	pauseResp, pauseErr := env.svc.Pause(ctx, PauseRequest{Target: "main", RequestedBy: "ops", Reason: "maintenance"})
	cancel()
	elapsed := time.Since(pauseStart)
	if pauseErr != nil {
		env.unblock()
		t.Fatalf("Pause while submit fetch was blocked returned %v after %s, want success within 2s", pauseErr, elapsed)
	}
	if elapsed >= 2*time.Second {
		env.unblock()
		t.Fatalf("Pause while submit fetch was blocked took %s, want under 2s", elapsed)
	}
	if pauseResp.State != "paused" {
		env.unblock()
		t.Fatalf("Pause response state = %q, want paused", pauseResp.State)
	}
	env.unblock()
	outcome := awaitSubmit(t, results, "submit after fetch release")
	perr := submitCheckProblem(t, outcome.err, http.StatusConflict, "invalid-state")
	if perr.Title != "target is paused" {
		t.Errorf("submit problem title = %q, want %q", perr.Title, "target is paused")
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("loading target after rejected submit: found=%v err=%v", found, err)
	}
	if !row.Paused || row.PausedReason != "maintenance" {
		t.Errorf("target after rejected submit = paused %v reason %q, want paused with maintenance", row.Paused, row.PausedReason)
	}
	if count := submitTestCount(t, env.db, "segments"); count != 0 {
		t.Errorf("segments = %d, want 0", count)
	}
	for _, event := range submitStoredEvents(t, env.db, env.svc.repoKey(), "main") {
		if event.Type == "segment_accepted" {
			t.Errorf("rejected submit stored segment_accepted event: %+v", event)
		}
	}
}

func TestSubmitUrgentCancelDoesNotWaitForValidation(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	gh := fixture.githubBranches()
	gh.setBranch("train/main/urgent", fixture.seg2)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	seed, err := svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("seeding first segment: %v", err)
	}
	entered, release := blockBranchHead(t, gh, "train/main/urgent", fixture.seg2)
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: "train/main/urgent", Head: fixture.seg2,
			Base: fixture.seg1, Mode: "urgent", Reason: "hotfix", RequestedBy: "alice",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		release()
		t.Fatal("urgent submit did not reach blocked branch head read")
	}

	cancelStart := time.Now()
	cancelCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, cancelErr := svc.Cancel(cancelCtx, CancelRequest{ID: seed.SegmentID, Reason: "replaced", RequestedBy: "ops"})
	cancel()
	cancelElapsed := time.Since(cancelStart)
	if cancelErr != nil {
		release()
		t.Fatalf("Cancel while urgent submit validation was blocked returned %v after %s, want success within 2s", cancelErr, cancelElapsed)
	}
	if cancelElapsed >= 2*time.Second {
		release()
		t.Fatalf("Cancel while urgent submit validation was blocked took %s, want under 2s", cancelElapsed)
	}
	release()
	outcome := awaitSubmit(t, results, "urgent submit after cancel")
	perr := submitCheckProblem(t, outcome.err, http.StatusConflict, "conflict")
	if perr.Title != "base is not an insert point" {
		t.Errorf("urgent submit problem title = %q, want base is not an insert point", perr.Title)
	}
	points := submitExtStrings(t, perr.Ext, "insert_points")
	for _, point := range points {
		if point == fixture.seg1 {
			t.Errorf("insert_points = %v, must not contain canceled segment head %s", points, fixture.seg1)
		}
	}
	if !submitStringsEqual(points, []string{fixture.base}) {
		t.Errorf("insert_points = %v, want [%s]", points, fixture.base)
	}
	if got := submitExtString(t, perr.Ext, "next_base"); got != fixture.base {
		t.Errorf("next_base = %q, want %q", got, fixture.base)
	}
	if count := submitTestCount(t, db, "segments"); count != 1 {
		t.Errorf("segments = %d, want 1 (only the canceled seed)", count)
	}
}

type targetMissingValidationEnv struct {
	fixture *submitGitFixture
	branch  string
	head    string
	gh      *fakeGitHub
	svc     *Service
	db      *gorm.DB
	old     *targetActor
	entered chan struct{}
	release func()
	results chan submitAsyncOutcome
}

func newTargetMissingValidationEnv(t *testing.T) *targetMissingValidationEnv {
	t.Helper()
	fixture := newSubmitGitFixture(t)
	branch := "train/main/seg"
	head := fixture.CommitBranch(fixture.base, branch, "seg")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	old := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	entered, release := blockBranchHead(t, gh, branch, head)
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		release()
		t.Fatal("submit did not reach blocked branch head read")
	}
	return &targetMissingValidationEnv{
		fixture: fixture, branch: branch, head: head, gh: gh, svc: svc, db: db,
		old: old, entered: entered, release: release, results: results,
	}
}

func TestSubmitTargetDeletedDuringValidation(t *testing.T) {
	env := newTargetMissingValidationEnv(t)
	env.gh.removeBranch("main")
	tickCtx, tickCancel := context.WithTimeout(context.Background(), 2*time.Second)
	tickErr := env.svc.TickNow(tickCtx, "main")
	tickCancel()
	if tickErr != nil {
		env.release()
		t.Fatalf("TickNow while submit validation was blocked returned %v, want completion within 2s", tickErr)
	}
	env.release()
	outcome := awaitSubmit(t, env.results, "submit after target branch deletion")
	submitCheckProblem(t, outcome.err, http.StatusNotFound, "not-found")
	if count := submitTestCount(t, env.db, "segments"); count != 0 {
		t.Errorf("segments = %d, want 0", count)
	}
	for _, event := range submitStoredEvents(t, env.db, env.svc.repoKey(), "main") {
		if event.Type == "segment_accepted" {
			t.Errorf("submit after target deletion stored segment_accepted: %+v", event)
		}
	}
}

func TestSubmitTargetRestoredDuringValidation(t *testing.T) {
	env := newTargetMissingValidationEnv(t)
	env.gh.removeBranch("main")
	tickCtx, tickCancel := context.WithTimeout(context.Background(), 2*time.Second)
	tickErr := env.svc.TickNow(tickCtx, "main")
	tickCancel()
	if tickErr != nil {
		env.release()
		t.Fatalf("TickNow while submit validation was blocked returned %v, want completion within 2s", tickErr)
	}
	env.gh.setBranch("main", env.fixture.base)
	newActor, perr := env.svc.actorFor(context.Background(), "main", targetAutoRegister)
	if perr != nil {
		env.release()
		t.Fatalf("re-registering target main: %v", perr)
	}
	if newActor == env.old {
		env.release()
		t.Fatal("target re-registration reused the retired actor")
	}
	watcher := newTestWatcher(8)
	if _, ok := newActor.subscribeWatch(context.Background(), watcher); !ok {
		env.release()
		t.Fatal("subscribing watcher to re-registered target actor failed")
	}
	env.release()
	outcome := awaitSubmit(t, env.results, "submit after target restore")
	if outcome.err != nil {
		t.Fatalf("submit after target restore: %v", outcome.err)
	}
	if outcome.resp.State != "accepted" || outcome.resp.SegmentID == 0 {
		t.Errorf("restored submit response = %+v, want accepted with segment id", outcome.resp)
	}
	events := watcher.snapshot()
	accepted := 0
	for _, event := range events {
		if event.Type == "segment_accepted" && event.SegmentID == outcome.resp.SegmentID {
			accepted++
		}
	}
	if accepted != 1 {
		t.Errorf("new watcher segment_accepted events = %d (events %+v), want 1 for segment %d", accepted, events, outcome.resp.SegmentID)
	}
}

func TestSubmitConcurrentDifferentBranchesRecheckNextBase(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branchA := fixture.CommitBranch(fixture.base, "train/main/a", "a")
	branchB := fixture.CommitBranch(fixture.base, "train/main/b", "b")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/a", branchA)
	gh.setBranch("train/main/b", branchB)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	release := blockActorTask(t, actor)

	reqA := SubmitRequest{Target: "main", Branch: "train/main/a", Head: branchA, Base: fixture.base, RequestedBy: "alice"}
	reqB := SubmitRequest{Target: "main", Branch: "train/main/b", Head: branchB, Base: fixture.base, RequestedBy: "bob"}
	results := make(chan submitAsyncOutcome, 2)
	for _, req := range []SubmitRequest{reqA, reqB} {
		req := req
		go func() {
			resp, err := svc.Submit(context.Background(), req)
			results <- submitAsyncOutcome{resp: resp, err: err}
		}()
	}
	waitForActorPending(t, actor, 3)
	release()

	var accepted []submitAsyncOutcome
	var conflicts []*problem.Error
	for i := 0; i < 2; i++ {
		outcome := awaitSubmit(t, results, "concurrent submit")
		if outcome.err == nil {
			accepted = append(accepted, outcome)
			continue
		}
		conflicts = append(conflicts, submitCheckProblem(t, outcome.err, http.StatusConflict, "conflict"))
	}
	if len(accepted) != 1 || len(conflicts) != 1 {
		t.Fatalf("concurrent results = %d accepted, %d conflicts; want 1 and 1", len(accepted), len(conflicts))
	}
	winner, found, err := svc.store.segmentByID(db, accepted[0].resp.SegmentID)
	if err != nil || !found {
		t.Fatalf("loading winning segment: found=%v err=%v", found, err)
	}
	perr := conflicts[0]
	if perr.Title != "base is stale" {
		t.Errorf("conflict title = %q, want base is stale", perr.Title)
	}
	if got := submitExtString(t, perr.Ext, "next_base"); got != winner.Head {
		t.Errorf("conflict next_base = %q, want winner head %q", got, winner.Head)
	}
	if got := submitExtString(t, perr.Ext, "current_target_head"); got != fixture.base {
		t.Errorf("conflict current_target_head = %q, want %q", got, fixture.base)
	}
	if count := submitTestCount(t, db, "segments"); count != 1 {
		t.Errorf("segments = %d, want 1", count)
	}
	if count := countSubmitEventsByType(t, db, svc.repoKey(), "main", "segment_accepted"); count != 1 {
		t.Errorf("segment_accepted events = %d, want 1", count)
	}
}

func countSubmitEventsByType(t *testing.T, db *gorm.DB, repo, target, eventType string) int {
	t.Helper()
	count := 0
	for _, event := range submitStoredEvents(t, db, repo, target) {
		if event.Type == eventType {
			count++
		}
	}
	return count
}

func TestSubmitCapacityLastSlotConcurrent(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	seg0 := fixture.CommitBranch(fixture.base, "train/main/0", "seg0")
	branchA := fixture.CommitBranch(seg0, "train/main/a", "a")
	branchB := fixture.CommitBranch(seg0, "train/main/b", "b")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/0", seg0)
	gh.setBranch("train/main/a", branchA)
	gh.setBranch("train/main/b", branchB)
	cfg := supportTestConfig()
	cfg.TrainCapacity = 2
	svc, db, _ := newSubmitTestEnv(t, cfg, gh, project)
	actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	if _, err := svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: "train/main/0", Head: seg0, Base: fixture.base, RequestedBy: "seed",
	}); err != nil {
		t.Fatalf("seeding first open segment: %v", err)
	}
	release := blockActorTask(t, actor)
	results := make(chan submitAsyncOutcome, 2)
	for _, req := range []SubmitRequest{
		{Target: "main", Branch: "train/main/a", Head: branchA, Base: seg0, RequestedBy: "alice"},
		{Target: "main", Branch: "train/main/b", Head: branchB, Base: seg0, RequestedBy: "bob"},
	} {
		req := req
		go func() {
			resp, err := svc.Submit(context.Background(), req)
			results <- submitAsyncOutcome{resp: resp, err: err}
		}()
	}
	waitForActorPending(t, actor, 3)
	release()

	accepted := 0
	conflicts := 0
	var winnerHead string
	var conflictErr *problem.Error
	for i := 0; i < 2; i++ {
		outcome := awaitSubmit(t, results, "capacity submit")
		if outcome.err == nil {
			accepted++
			seg, found, err := svc.store.segmentByID(db, outcome.resp.SegmentID)
			if err != nil || !found {
				t.Fatalf("loading winning segment: found=%v err=%v", found, err)
			}
			winnerHead = seg.Head
			continue
		}
		conflicts++
		conflictErr = submitCheckProblem(t, outcome.err, http.StatusConflict, "conflict")
	}
	if accepted != 1 || conflicts != 1 {
		t.Fatalf("capacity results = %d accepted, %d conflicts; want 1 and 1", accepted, conflicts)
	}
	if conflictErr.Title != "base is stale" {
		t.Errorf("capacity loser title = %q, want base is stale", conflictErr.Title)
	}
	if got := submitExtString(t, conflictErr.Ext, "next_base"); got != winnerHead {
		t.Errorf("capacity loser next_base = %q, want winner head %q", got, winnerHead)
	}
	open, err := svc.store.openSegments(db, svc.repoKey(), "main")
	if err != nil {
		t.Fatalf("listing open segments: %v", err)
	}
	if len(open) != cfg.TrainCapacity {
		t.Errorf("open segments = %d, want capacity %d", len(open), cfg.TrainCapacity)
	}
}

func TestSubmitDuplicateConcurrentReplay(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/dup"
	head := fixture.CommitBranch(fixture.base, branch, "dup")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	release := blockActorTask(t, actor)

	results := make(chan submitAsyncOutcome, 2)
	for i := 0; i < 2; i++ {
		go func() {
			resp, err := svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
			})
			results <- submitAsyncOutcome{resp: resp, err: err}
		}()
	}
	waitForActorPending(t, actor, 3)
	release()

	first := awaitSubmit(t, results, "first duplicate submit")
	second := awaitSubmit(t, results, "second duplicate submit")
	if first.err != nil || second.err != nil {
		t.Fatalf("duplicate submits returned errors: first=%v second=%v", first.err, second.err)
	}
	if first.resp.SegmentID == 0 || first.resp.SegmentID != second.resp.SegmentID {
		t.Errorf("duplicate submit segment ids = %d and %d, want equal non-zero", first.resp.SegmentID, second.resp.SegmentID)
	}
	if first.resp.State != "accepted" || second.resp.State != first.resp.State {
		t.Errorf("duplicate submit states = %q and %q, want accepted", first.resp.State, second.resp.State)
	}
	if first.resp.Position != 1 || second.resp.Position != 1 {
		t.Errorf("duplicate submit positions = %d and %d, want 1", first.resp.Position, second.resp.Position)
	}
	if count := submitTestCount(t, db, "segments"); count != 1 {
		t.Errorf("segments = %d, want 1", count)
	}
	if count := countSubmitEventsByType(t, db, svc.repoKey(), "main", "segment_accepted"); count != 1 {
		t.Errorf("segment_accepted events = %d, want 1", count)
	}
}

func TestSubmitQueuedWriteUsesTransactionTime(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/seg"
	head := fixture.CommitBranch(fixture.base, branch, "seg")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, clk := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)

	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	blockerDone := make(chan error, 1)
	earlierAt := supportTestTime
	advancedAt := supportTestTime.Add(5 * time.Minute)
	go func() {
		blockerDone <- actor.run(context.Background(), func() error {
			close(started)
			<-release
			if _, err := actor.commit(context.Background(), func(_ *gorm.DB, b *eventBatch) error {
				b.Add(EventDraft{
					Type: "target_paused",
					At:   earlierAt,
					Payload: TargetPausedPayload{
						Target: "main", SchemaVersion: 1, Since: earlierAt, Reason: "earlier", RequestedBy: "ops",
					},
				})
				return nil
			}); err != nil {
				return err
			}
			clk.Advance(5 * time.Minute)
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("blocking actor task did not start")
	}

	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	waitForActorPending(t, actor, 2)
	unblock()
	select {
	case err := <-blockerDone:
		if err != nil {
			t.Fatalf("blocking actor task: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocking actor task did not finish")
	}
	outcome := awaitSubmit(t, results, "queued submit")
	if outcome.err != nil {
		t.Fatalf("queued submit: %v", outcome.err)
	}
	if !outcome.resp.AcceptedAt.Equal(advancedAt) {
		t.Errorf("accepted_at = %v, want advanced time %v", outcome.resp.AcceptedAt, advancedAt)
	}
	events := submitStoredEvents(t, db, svc.repoKey(), "main")
	var earlier, accepted *eventRow
	for i := range events {
		switch events[i].Type {
		case "target_paused":
			earlier = &events[i]
		case "segment_accepted":
			accepted = &events[i]
		}
	}
	if earlier == nil || accepted == nil {
		t.Fatalf("stored events = %+v, want target_paused and segment_accepted", events)
	}
	if !accepted.At.Equal(advancedAt) {
		t.Errorf("segment_accepted at = %v, want %v", accepted.At, advancedAt)
	}
	if accepted.At.Before(earlier.At) {
		t.Errorf("segment_accepted at %v is earlier than preceding event at %v", accepted.At, earlier.At)
	}
}

func TestSubmitReplayDoesNotEnterActor(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/replay"
	head := fixture.CommitBranch(fixture.base, branch, "replay")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	first, err := svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("initial submit: %v", err)
	}
	release := blockActorTask(t, actor)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	replay, err := svc.Submit(ctx, SubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
	})
	release()
	if err != nil {
		t.Fatalf("replay while actor is blocked returned %v, want immediate replay", err)
	}
	if replay.SegmentID != first.SegmentID || replay.Position != first.Position || replay.Cursor != first.Cursor {
		t.Errorf("replay response = %+v, want matching original %+v", replay, first)
	}
	if count := submitTestCount(t, db, "segments"); count != 1 {
		t.Errorf("segments = %d, want 1", count)
	}
}

func TestSubmitStateChangedBeforeWriteTransaction(t *testing.T) {
	t.Run("next_base changed", func(t *testing.T) {
		fixture := newSubmitGitFixture(t)
		branchA := fixture.CommitBranch(fixture.base, "train/main/a", "a")
		branchB := fixture.CommitBranch(fixture.base, "train/main/b", "b")
		project := fixture.CloneProject()
		gh := newFakeGitHub()
		gh.setBranch("main", fixture.base)
		gh.setBranch("train/main/a", branchA)
		gh.setBranch("train/main/b", branchB)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
		actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
		release := blockActorTask(t, actor)
		results := make(chan submitAsyncOutcome, 1)
		go func() {
			resp, err := svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: "train/main/a", Head: branchA, Base: fixture.base, RequestedBy: "alice",
			})
			results <- submitAsyncOutcome{resp: resp, err: err}
		}()
		waitForActorPending(t, actor, 2)
		competitor := segmentRow{
			Repo: svc.repoKey(), Target: "main", Branch: "train/main/b", Kind: "segment",
			Base: fixture.base, Head: branchB, RequestedBy: "bob", State: "accepted", AcceptedAt: supportTestTime,
		}
		if err := svc.store.insertSegment(db, &competitor); err != nil {
			release()
			t.Fatalf("inserting competing segment: %v", err)
		}
		release()
		outcome := awaitSubmit(t, results, "submit after next_base change")
		perr := submitCheckProblem(t, outcome.err, http.StatusConflict, "conflict")
		if perr.Title != "base is stale" {
			t.Errorf("problem title = %q, want base is stale", perr.Title)
		}
		if got := submitExtString(t, perr.Ext, "next_base"); got != branchB {
			t.Errorf("next_base = %q, want %q", got, branchB)
		}
		if got := submitExtString(t, perr.Ext, "current_target_head"); got != fixture.base {
			t.Errorf("current_target_head = %q, want %q", got, fixture.base)
		}
		if count := submitTestCount(t, db, "segments"); count != 1 {
			t.Errorf("segments = %d, want 1", count)
		}
	})

	t.Run("urgent insert point gone", func(t *testing.T) {
		fixture := newSubmitChainFixture(t)
		gh := fixture.githubBranches()
		gh.setBranch("train/main/urgent", fixture.seg2)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
		seed, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev",
		})
		if err != nil {
			t.Fatalf("seeding first segment: %v", err)
		}
		release := blockActorTask(t, actor)
		results := make(chan submitAsyncOutcome, 1)
		go func() {
			resp, err := svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: "train/main/urgent", Head: fixture.seg2,
				Base: fixture.seg1, Mode: "urgent", Reason: "hotfix", RequestedBy: "alice",
			})
			results <- submitAsyncOutcome{resp: resp, err: err}
		}()
		waitForActorPending(t, actor, 2)
		ended := supportTestTime
		seg, found, err := svc.store.segmentByID(db, seed.SegmentID)
		if err != nil || !found {
			release()
			t.Fatalf("loading seeded segment: found=%v err=%v", found, err)
		}
		seg.Ended = &ended
		seg.State = "voided"
		if err := svc.store.updateSegment(db, seg); err != nil {
			release()
			t.Fatalf("ending insertion point segment: %v", err)
		}
		release()
		outcome := awaitSubmit(t, results, "urgent submit after insertion point ended")
		perr := submitCheckProblem(t, outcome.err, http.StatusConflict, "conflict")
		if perr.Title != "base is not an insert point" {
			t.Errorf("problem title = %q, want base is not an insert point", perr.Title)
		}
		points := submitExtStrings(t, perr.Ext, "insert_points")
		if !submitStringsEqual(points, []string{fixture.base}) {
			t.Errorf("insert_points = %v, want [%s]", points, fixture.base)
		}
	})

	t.Run("target paused", func(t *testing.T) {
		fixture := newSubmitGitFixture(t)
		branch := "train/main/paused"
		head := fixture.CommitBranch(fixture.base, branch, "paused")
		project := fixture.CloneProject()
		gh := newFakeGitHub()
		gh.setBranch("main", fixture.base)
		gh.setBranch(branch, head)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
		actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
		release := blockActorTask(t, actor)
		results := make(chan submitAsyncOutcome, 1)
		go func() {
			resp, err := svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
			})
			results <- submitAsyncOutcome{resp: resp, err: err}
		}()
		waitForActorPending(t, actor, 2)
		if err := svc.store.updateTargetColumns(db, svc.repoKey(), "main", map[string]any{"paused": true, "paused_reason": "maintenance"}); err != nil {
			release()
			t.Fatalf("pausing target in database: %v", err)
		}
		release()
		outcome := awaitSubmit(t, results, "submit after target paused")
		perr := submitCheckProblem(t, outcome.err, http.StatusConflict, "invalid-state")
		if perr.Title != "target is paused" {
			t.Errorf("problem title = %q, want target is paused", perr.Title)
		}
		row, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
		if err != nil || !found {
			t.Fatalf("loading target after rejection: found=%v err=%v", found, err)
		}
		if !row.Paused {
			t.Error("target paused flag was cleared by rejected submit")
		}
		if count := submitTestCount(t, db, "segments"); count != 0 {
			t.Errorf("segments = %d, want 0", count)
		}
	})

	t.Run("target broke", func(t *testing.T) {
		fixture := newSubmitGitFixture(t)
		branch := "train/main/broken"
		head := fixture.CommitBranch(fixture.base, branch, "broken")
		project := fixture.CloneProject()
		gh := newFakeGitHub()
		gh.setBranch("main", fixture.base)
		gh.setBranch(branch, head)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
		actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
		release := blockActorTask(t, actor)
		results := make(chan submitAsyncOutcome, 1)
		go func() {
			resp, err := svc.Submit(context.Background(), SubmitRequest{
				Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
			})
			results <- submitAsyncOutcome{resp: resp, err: err}
		}()
		waitForActorPending(t, actor, 2)
		if err := svc.store.updateTargetColumns(db, svc.repoKey(), "main", map[string]any{
			"broken_at": supportTestTime, "broken_head": fixture.base,
		}); err != nil {
			release()
			t.Fatalf("marking target broken in database: %v", err)
		}
		release()
		outcome := awaitSubmit(t, results, "submit after target broke")
		perr := submitCheckProblem(t, outcome.err, http.StatusConflict, "invalid-state")
		if perr.Title != "target is broken" {
			t.Errorf("problem title = %q, want target is broken", perr.Title)
		}
		row, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
		if err != nil || !found {
			t.Fatalf("loading target after rejection: found=%v err=%v", found, err)
		}
		if !submitTargetBroken(row) {
			t.Error("target breakage fields were cleared by rejected submit")
		}
		if count := submitTestCount(t, db, "segments"); count != 0 {
			t.Errorf("segments = %d, want 0", count)
		}
	})
}

func TestSubmitBranchPushedAgainDuringValidation(t *testing.T) {
	env := newBlockedSubmitFetchEnv(t, "train/main/seg")
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := env.svc.Submit(context.Background(), env.requestValue)
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	if !waitForFetchStarts(t, env.stateDir, 1, 2*time.Second) {
		env.unblock()
		t.Fatal("submit did not start a blocked fetch")
	}
	pushedHead := strings.Repeat("f", 40)
	env.gh.setBranch("train/main/seg", pushedHead)
	env.unblock()
	outcome := awaitSubmit(t, results, "submit after branch push")
	if outcome.err != nil {
		t.Fatalf("submit after branch push during validation: %v", outcome.err)
	}
	if outcome.resp.State != "accepted" {
		t.Errorf("submit response state = %q, want accepted", outcome.resp.State)
	}
	if err := env.svc.TickNow(context.Background(), "main"); err != nil {
		t.Fatalf("tick after branch push: %v", err)
	}
	open, err := env.svc.store.openSegments(env.db, env.svc.repoKey(), "main")
	if err != nil {
		t.Fatalf("listing open segments after tick: %v", err)
	}
	if len(open) != 0 {
		t.Errorf("open segments after branch_changed tick = %+v, want none", open)
	}
	if count := countSubmitEventsByType(t, env.db, env.svc.repoKey(), "main", "segment_voided"); count == 0 {
		t.Errorf("no segment_voided event after branch_changed tick")
	}
}

func TestSubmitRetriesOnceWhenActorStops(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/stopped"
	head := fixture.CommitBranch(fixture.base, branch, "stopped")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	oldActor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	oldWatcher := newTestWatcher(8)
	if _, ok := oldActor.subscribeWatch(context.Background(), oldWatcher); !ok {
		t.Fatal("subscribing watcher to old actor failed")
	}
	release := blockActorTask(t, oldActor)
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	waitForActorPending(t, oldActor, 2)
	svc.retireActor(oldActor)
	waitForActorStopping(t, oldActor)
	release()
	outcome := awaitSubmit(t, results, "submit retried on successor actor")
	if outcome.err != nil {
		t.Fatalf("submit after actor retired: %v", outcome.err)
	}
	if outcome.resp.State != "accepted" {
		t.Errorf("response state = %q, want accepted", outcome.resp.State)
	}
	if count := submitTestCount(t, db, "segments"); count != 1 {
		t.Errorf("segments = %d, want 1", count)
	}
	if count := countSubmitEventsByType(t, db, svc.repoKey(), "main", "segment_accepted"); count != 1 {
		t.Errorf("segment_accepted events = %d, want 1", count)
	}
	for _, event := range oldWatcher.snapshot() {
		if event.Type == "segment_accepted" {
			t.Errorf("retired actor watcher received segment_accepted: %+v", event)
		}
	}
	current, ok := svc.actorByTarget("main")
	if !ok || current == oldActor {
		t.Errorf("actor after retry = %v (present=%v), want a new actor distinct from retired %p", current, ok, oldActor)
	}
}

func TestSubmitRetrySeesInvalidTarget(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branch := "train/main/invalid"
	head := fixture.CommitBranch(fixture.base, branch, "invalid")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch(branch, head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	oldActor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	release := blockActorTask(t, oldActor)
	results := make(chan submitAsyncOutcome, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: fixture.base, RequestedBy: "dev",
		})
		results <- submitAsyncOutcome{resp: resp, err: err}
	}()
	waitForActorPending(t, oldActor, 2)
	if err := svc.store.updateTargetColumns(db, svc.repoKey(), "main", map[string]any{"invalid_at": supportTestTime}); err != nil {
		release()
		t.Fatalf("invalidating target: %v", err)
	}
	svc.retireActor(oldActor)
	waitForActorStopping(t, oldActor)
	release()
	outcome := awaitSubmit(t, results, "submit after actor retired and target invalidated")
	submitCheckProblem(t, outcome.err, http.StatusNotFound, "not-found")
	if count := submitTestCount(t, db, "segments"); count != 0 {
		t.Errorf("segments = %d, want 0", count)
	}
}
