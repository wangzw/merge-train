package train

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/problem"
)

// TestRegisterAutoRegisterAllowedAndMissingTarget checks that status auto-registers an allowed target and reports a missing target as not-found.
func TestRegisterAutoRegisterAllowedAndMissingTarget(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
		gh.setBranch("integ/release-1", "head-rel-1")
	})
	env.start(t)
	ctx := context.Background()

	actor, perr := env.svc.actorFor(ctx, "integ/release-1", targetAutoRegister)
	if perr != nil {
		t.Fatalf("auto-registering temporary target: %v", perr)
	}
	if actor == nil || actor.target != "integ/release-1" {
		t.Fatalf("actor = %+v, want target integ/release-1", actor)
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "integ/release-1")
	if err != nil || !found {
		t.Fatalf("loading auto-registered target: found=%v err=%v", found, err)
	}
	if row.TargetHead != "head-rel-1" || row.NextBase != "head-rel-1" || row.LastLandedHead != "head-rel-1" {
		t.Errorf("baseline = target_head=%q next_base=%q last_landed_head=%q, want head-rel-1", row.TargetHead, row.NextBase, row.LastLandedHead)
	}
	if row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) || !row.Updated.Equal(env.now) {
		t.Errorf("timestamps observed_at=%v updated=%v, want %v", row.ObservedAt, row.Updated, env.now)
	}
	if row.InvalidAt != nil {
		t.Errorf("invalid_at = %v, want nil", row.InvalidAt)
	}
	if calls := env.gh.branchHeadCallCount("integ/release-1"); calls != 1 {
		t.Errorf("BranchHead calls = %d, want 1", calls)
	}

	again, perr := env.svc.actorFor(ctx, "integ/release-1", targetAutoRegister)
	if perr != nil {
		t.Fatalf("second actorFor: %v", perr)
	}
	if again != actor {
		t.Error("second actorFor returned a different actor")
	}
	if calls := env.gh.branchHeadCallCount("integ/release-1"); calls != 1 {
		t.Errorf("BranchHead calls after valid lookup = %d, want 1", calls)
	}

	_, perr = env.svc.actorFor(ctx, "integ/missing", targetAutoRegister)
	if perr == nil {
		t.Fatal("actorFor on missing branch succeeded")
	}
	code, status, _ := problemCode(t, perr)
	if code != "urn:merge-train:not-found" || status != 404 {
		t.Errorf("missing target problem = %s/%d, want not-found/404", code, status)
	}
	if calls := env.gh.branchHeadCallCount("integ/missing"); calls != 1 {
		t.Errorf("BranchHead calls for missing branch = %d, want 1", calls)
	}
	if _, found, err := env.svc.store.targetByKey(env.db, env.repo, "integ/missing"); err != nil || found {
		t.Errorf("missing target record created: found=%v err=%v", found, err)
	}

	mainActor, perr := env.svc.actorFor(ctx, "main", targetAutoRegister)
	if perr != nil {
		t.Fatalf("initializing default target: %v", perr)
	}
	if mainActor == nil {
		t.Fatal("default target actor is nil")
	}
	mainRow, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading default target: found=%v err=%v", found, err)
	}
	if mainRow.TargetHead != "head-0" || mainRow.NextBase != "head-0" || mainRow.LastLandedHead != "head-0" {
		t.Errorf("default baseline = %q/%q/%q, want head-0", mainRow.TargetHead, mainRow.NextBase, mainRow.LastLandedHead)
	}
	if calls := env.gh.branchHeadCallCount("main"); calls != 1 {
		t.Errorf("default BranchHead calls = %d, want 1", calls)
	}
}

// TestRegisterRejectDisallowedTarget checks that a target outside allowed-targets is rejected with invalid-request extensions.
func TestRegisterRejectDisallowedTarget(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.start(t)
	ctx := context.Background()

	for _, target := range []string{"feature/x", "integ/a/b"} {
		_, perr := env.svc.actorFor(ctx, target, targetAutoRegister)
		if perr == nil {
			t.Fatalf("actorFor(%q) succeeded", target)
		}
		code, status, ext := problemCode(t, perr)
		if code != "urn:merge-train:invalid-request" || status != 400 {
			t.Errorf("actorFor(%q) problem = %s/%d, want invalid-request/400", target, code, status)
		}
		if ext["target"] != target {
			t.Errorf("actorFor(%q) target extension = %v", target, ext["target"])
		}
		allowed, ok := ext["allowed_targets"].([]string)
		if !ok || !reflect.DeepEqual(allowed, []string{"main", "integ/*"}) {
			t.Errorf("actorFor(%q) allowed_targets extension = %#v, want configured patterns", target, ext["allowed_targets"])
		}
		if _, found, err := env.svc.store.targetByKey(env.db, env.repo, target); err != nil || found {
			t.Errorf("rejected target %q record created: found=%v err=%v", target, found, err)
		}
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls for rejected targets = %d, want 0", calls)
	}

	_, perr := env.svc.actorFor(ctx, "feature/x", targetExistingOnly)
	if perr == nil {
		t.Fatal("existingOnly actorFor on disallowed target succeeded")
	}
	code, status, ext := problemCode(t, perr)
	if code != "urn:merge-train:invalid-request" || status != 400 {
		t.Errorf("existingOnly disallowed problem = %s/%d, want invalid-request/400", code, status)
	}
	if ext["target"] != "feature/x" {
		t.Errorf("existingOnly target extension = %v", ext["target"])
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls after existingOnly rejection = %d, want 0", calls)
	}
}

// TestRegisterConcurrentMaxTargets checks that concurrent first requests never register more than max_targets targets.
func TestRegisterConcurrentMaxTargets(t *testing.T) {
	t.Run("distinct targets do not exceed max_targets", func(t *testing.T) {
		const maxTargets = 3
		const workers = 12
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.MaxTargets = maxTargets
			gh.setBranch("main", "head-0")
			for i := 0; i < workers; i++ {
				target := "integ/t" + string(rune('a'+i))
				gh.setBranch(target, "head-"+target)
			}
		})
		env.start(t)
		ctx := context.Background()
		targets := make([]string, workers)
		for i := range targets {
			targets[i] = "integ/t" + string(rune('a'+i))
		}
		begin := make(chan struct{})
		var wg sync.WaitGroup
		results := make([]*problem.Error, workers)
		actors := make([]*targetActor, workers)
		for i := range targets {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-begin
				actors[i], results[i] = env.svc.actorFor(ctx, targets[i], targetAutoRegister)
			}(i)
		}
		close(begin)
		wg.Wait()

		successes := 0
		conflicts := 0
		for i, perr := range results {
			if perr == nil {
				successes++
				if actors[i] == nil {
					t.Errorf("success %d has nil actor", i)
				}
				continue
			}
			conflicts++
			if perr.Type != problem.ProblemTypePrefix+"conflict" || perr.Status != 409 {
				t.Errorf("target %s problem = %s/%d, want conflict/409", targets[i], perr.Type, perr.Status)
			}
			if perr.Ext["max_targets"] != maxTargets {
				t.Errorf("target %s max_targets extension = %v, want %d", targets[i], perr.Ext["max_targets"], maxTargets)
			}
		}
		if successes != maxTargets-1 {
			t.Errorf("successful registrations = %d, want %d", successes, maxTargets-1)
		}
		if conflicts != workers-successes {
			t.Errorf("conflicts = %d, want %d", conflicts, workers-successes)
		}
		count, err := env.svc.countTargets()
		if err != nil {
			t.Fatalf("counting targets: %v", err)
		}
		if count != maxTargets {
			t.Errorf("registered target count = %d, want %d", count, maxTargets)
		}
		if calls := env.gh.totalBranchHeadCalls(); calls != successes {
			t.Errorf("BranchHead calls = %d, want %d", calls, successes)
		}
	})

	t.Run("same target registers once", func(t *testing.T) {
		const workers = 8
		env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.MaxTargets = 4
			gh.setBranch("main", "head-0")
			gh.setBranch("integ/same", "head-same")
		})
		env.start(t)
		ctx := context.Background()
		begin := make(chan struct{})
		var wg sync.WaitGroup
		actors := make([]*targetActor, workers)
		results := make([]*problem.Error, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-begin
				actors[i], results[i] = env.svc.actorFor(ctx, "integ/same", targetAutoRegister)
			}(i)
		}
		close(begin)
		wg.Wait()
		for i, perr := range results {
			if perr != nil {
				t.Fatalf("worker %d actorFor: %v", i, perr)
			}
			if actors[i] != actors[0] {
				t.Errorf("worker %d got a different actor", i)
			}
		}
		if calls := env.gh.branchHeadCallCount("integ/same"); calls != 1 {
			t.Errorf("BranchHead calls for same target = %d, want 1", calls)
		}
		count, err := env.svc.countTargets()
		if err != nil {
			t.Fatalf("counting targets: %v", err)
		}
		if count != 2 {
			t.Errorf("registered target count = %d, want 2", count)
		}
	})
}

// TestRegisterInvalidRecoveryAndExistingValidNoGitHub checks that an invalid target recovers when its branch reappears and status of a valid target makes no GitHub call.
func TestRegisterInvalidRecoveryAndExistingValidNoGitHub(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
		gh.setBranch("integ/valid", "head-valid")
	})
	env.start(t)
	ctx := context.Background()

	env.gh.removeBranch("main")
	_, perr := env.svc.actorFor(ctx, "main", targetAutoRegister)
	if perr == nil || perr.Type != problem.ProblemTypePrefix+"not-found" {
		t.Fatalf("first read on missing default branch problem = %v, want not-found", perr)
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading default target: found=%v err=%v", found, err)
	}
	if row.InvalidAt == nil || !row.InvalidAt.Equal(env.now) {
		t.Errorf("invalid_at = %v, want %v", row.InvalidAt, env.now)
	}
	if calls := env.gh.branchHeadCallCount("main"); calls != 1 {
		t.Errorf("BranchHead calls after first missing read = %d, want 1", calls)
	}

	if _, perr := env.svc.actorFor(ctx, "main", targetExistingOnly); perr == nil || perr.Type != problem.ProblemTypePrefix+"not-found" {
		t.Fatalf("existingOnly on invalid target problem = %v, want not-found", perr)
	}
	if calls := env.gh.branchHeadCallCount("main"); calls != 1 {
		t.Errorf("existingOnly accessed GitHub: calls = %d, want 1", calls)
	}

	env.gh.setBranch("main", "new-head")
	actor, perr := env.svc.actorFor(ctx, "main", targetAutoRegister)
	if perr != nil {
		t.Fatalf("recovering invalid target: %v", perr)
	}
	if actor == nil {
		t.Fatal("recovered actor is nil")
	}
	row, found, err = env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading recovered target: found=%v err=%v", found, err)
	}
	if row.InvalidAt != nil {
		t.Errorf("invalid_at = %v, want nil after recovery", row.InvalidAt)
	}
	if row.TargetHead != "new-head" || row.LastLandedHead != "new-head" || row.NextBase != "new-head" {
		t.Errorf("recovered baseline = %q/%q/%q, want new-head", row.TargetHead, row.LastLandedHead, row.NextBase)
	}
	if row.ObservedAt == nil || !row.ObservedAt.Equal(env.now) {
		t.Errorf("recovered observed_at = %v, want %v", row.ObservedAt, env.now)
	}
	if calls := env.gh.branchHeadCallCount("main"); calls != 2 {
		t.Errorf("BranchHead calls after recovery = %d, want 2", calls)
	}

	recoveredAgain, perr := env.svc.actorFor(ctx, "main", targetAutoRegister)
	if perr != nil || recoveredAgain != actor {
		t.Fatalf("second lookup after recovery = actor %p err %v, want %p", recoveredAgain, perr, actor)
	}
	if calls := env.gh.branchHeadCallCount("main"); calls != 2 {
		t.Errorf("valid target lookup called GitHub: calls = %d, want 2", calls)
	}

	validRow := targetRow{
		Repo:           env.repo,
		Target:         "integ/valid",
		TargetHead:     "seeded-head",
		NextBase:       "seeded-head",
		LastLandedHead: "seeded-head",
		ObservedAt:     supportTimePtr(env.now.Add(-time.Hour)),
		Updated:        env.now.Add(-time.Hour),
	}
	if err := env.svc.store.createTarget(env.db, validRow); err != nil {
		t.Fatalf("seeding valid target: %v", err)
	}
	validActor, perr := env.svc.actorFor(ctx, "integ/valid", targetAutoRegister)
	if perr != nil || validActor == nil {
		t.Fatalf("existing valid actorFor = actor %v err %v", validActor, perr)
	}
	if calls := env.gh.branchHeadCallCount("integ/valid"); calls != 0 {
		t.Errorf("existing valid target accessed GitHub: calls = %d, want 0", calls)
	}
	unchanged, found, err := env.svc.store.targetByKey(env.db, env.repo, "integ/valid")
	if err != nil || !found {
		t.Fatalf("loading seeded target: found=%v err=%v", found, err)
	}
	if unchanged.TargetHead != "seeded-head" || unchanged.ObservedAt == nil || !unchanged.ObservedAt.Equal(env.now.Add(-time.Hour)) {
		t.Errorf("valid target changed without need: %+v", unchanged)
	}

	if _, perr := env.svc.actorFor(ctx, "integ/unknown", targetExistingOnly); perr == nil || perr.Type != problem.ProblemTypePrefix+"not-found" {
		t.Fatalf("existingOnly unknown target problem = %v, want not-found", perr)
	}
	if calls := env.gh.branchHeadCallCount("integ/unknown"); calls != 0 {
		t.Errorf("existingOnly unknown target accessed GitHub: calls = %d", calls)
	}
}

// TestRegisterSlowBranchHeadDoesNotBlockValidTarget checks that a slow branch read for one target does not block status or events for another target.
func TestRegisterSlowBranchHeadDoesNotBlockValidTarget(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
		gh.setBranch("integ/slow", "head-slow")
	})
	env.start(t)
	ctx := context.Background()
	if _, perr := env.svc.actorFor(ctx, "main", targetAutoRegister); perr != nil {
		t.Fatalf("registering main target: %v", perr)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch == "integ/slow" {
			close(entered)
			<-release
			return "head-slow", nil, true
		}
		return "", nil, false
	})
	slowDone := make(chan error, 1)
	go func() {
		_, perr := env.svc.actorFor(ctx, "integ/slow", targetAutoRegister)
		if perr != nil {
			slowDone <- perr
			return
		}
		slowDone <- nil
	}()
	select {
	case <-entered:
	case <-time.After(testHangTimeout):
		t.Fatal("slow registration did not call BranchHead")
	}

	type statusResult struct {
		resp StatusResponse
		err  error
	}
	type eventsResult struct {
		resp EventsResponse
		err  error
	}
	statusCh := make(chan statusResult, 1)
	eventsCh := make(chan eventsResult, 1)
	go func() {
		resp, err := env.svc.Status(ctx, StatusRequest{Target: "main"})
		statusCh <- statusResult{resp: resp, err: err}
	}()
	go func() {
		resp, err := env.svc.Events(ctx, EventsRequest{Target: "main"})
		eventsCh <- eventsResult{resp: resp, err: err}
	}()
	timeout := time.After(500 * time.Millisecond)
	var status statusResult
	var events eventsResult
	for i := 0; i < 2; i++ {
		select {
		case status = <-statusCh:
			statusCh = nil
		case events = <-eventsCh:
			eventsCh = nil
		case <-timeout:
			unblock()
			select {
			case <-slowDone:
			case <-time.After(testHangTimeout):
			}
			t.Fatal("status or events blocked behind another target's BranchHead")
		}
	}
	select {
	case err := <-slowDone:
		t.Fatalf("slow registration finished before release: %v", err)
	default:
	}
	if status.err != nil {
		t.Errorf("status of valid target: %v", status.err)
	}
	if status.resp.TargetHead != "head-0" {
		t.Errorf("status target_head = %q, want head-0", status.resp.TargetHead)
	}
	if events.err != nil {
		t.Errorf("events of valid target: %v", events.err)
	}
	if len(events.resp.Events) != 0 {
		t.Errorf("events of valid target = %+v, want empty", events.resp.Events)
	}

	unblock()
	select {
	case err := <-slowDone:
		if err != nil {
			t.Errorf("slow registration: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("slow registration did not finish after release")
	}
}

// TestRegisterInvalidWithConcurrentPauseKeepsPauseFields checks that invalid recovery and concurrent pause do not lose target fields.
func TestRegisterInvalidWithConcurrentPauseKeepsPauseFields(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	ctx := context.Background()
	actor, ok := env.svc.actorByTarget("main")
	if !ok {
		t.Fatal("default actor is missing")
	}
	blockerStarted := make(chan struct{})
	blockerRelease := make(chan struct{})
	var blockerOnce sync.Once
	releaseBlocker := func() { blockerOnce.Do(func() { close(blockerRelease) }) }
	defer releaseBlocker()
	blockerDone := make(chan error, 1)
	go func() {
		blockerDone <- actor.run(ctx, func() error {
			close(blockerStarted)
			<-blockerRelease
			return nil
		})
	}()
	select {
	case <-blockerStarted:
	case <-time.After(testHangTimeout):
		t.Fatal("actor blocker did not start")
	}

	pauseDone := make(chan error, 1)
	go func() {
		_, err := env.svc.Pause(ctx, PauseRequest{Target: "main", RequestedBy: "ops", Reason: "maintenance"})
		pauseDone <- err
	}()
	waitForActorPending(t, actor, 2)

	env.gh.removeBranch("main")
	headEntered := make(chan struct{})
	headRelease := make(chan struct{})
	var headOnce sync.Once
	releaseHead := func() { headOnce.Do(func() { close(headRelease) }) }
	defer releaseHead()
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch == "main" {
			close(headEntered)
			<-headRelease
		}
		return "", nil, false
	})
	statusDone := make(chan error, 1)
	go func() {
		_, err := env.svc.Status(ctx, StatusRequest{Target: "main"})
		statusDone <- err
	}()
	select {
	case <-headEntered:
	case <-time.After(testHangTimeout):
		t.Fatal("status registration did not call BranchHead")
	}

	releaseBlocker()
	select {
	case err := <-pauseDone:
		if err != nil {
			t.Fatalf("pause: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("pause did not finish after actor unblocked")
	}
	select {
	case err := <-blockerDone:
		if err != nil {
			t.Fatalf("actor blocker: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("actor blocker did not finish")
	}
	pausedRow, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading paused target: found=%v err=%v", found, err)
	}
	if !pausedRow.Paused || pausedRow.PausedReason != "maintenance" || pausedRow.PausedSince == nil || !pausedRow.PausedSince.Equal(env.now) {
		t.Fatalf("pause state before invalid write = %+v", pausedRow)
	}

	releaseHead()
	select {
	case err := <-statusDone:
		if err == nil {
			t.Fatal("status of missing branch succeeded")
		}
		code, status, _ := problemCode(t, err)
		if code != problem.ProblemTypePrefix+"not-found" || status != 404 {
			t.Errorf("status problem = %s/%d, want not-found/404", code, status)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("status did not finish after BranchHead released")
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after invalid write: found=%v err=%v", found, err)
	}
	if !row.Paused || row.PausedReason != "maintenance" || row.PausedSince == nil || !row.PausedSince.Equal(env.now) {
		t.Errorf("pause state clobbered by registration: %+v", row)
	}
	if row.InvalidAt == nil || !row.InvalidAt.Equal(env.now) {
		t.Errorf("invalid_at = %v, want %v", row.InvalidAt, env.now)
	}
}

// TestRegisterRejectEmptyTargetWithWildcard checks that an empty target name is rejected with invalid-request even when allowed-targets is "*".
func TestRegisterRejectEmptyTargetWithWildcard(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.AllowedTargets = []string{"*"}
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	ctx := context.Background()
	for _, mode := range []targetEntryMode{targetAutoRegister, targetExistingOnly} {
		_, perr := env.svc.actorFor(ctx, "", mode)
		if perr == nil {
			t.Fatalf("actorFor empty target mode %d succeeded", mode)
		}
		code, status, ext := problemCode(t, perr)
		if code != problem.ProblemTypePrefix+"invalid-request" || status != 400 {
			t.Errorf("actorFor empty target mode %d problem = %s/%d, want invalid-request/400", mode, code, status)
		}
		if ext["target"] != "" {
			t.Errorf("actorFor empty target mode %d target extension = %v, want empty", mode, ext["target"])
		}
		allowed, ok := ext["allowed_targets"].([]string)
		if !ok || !reflect.DeepEqual(allowed, []string{"*"}) {
			t.Errorf("actorFor empty target mode %d allowed_targets extension = %#v, want [*]", mode, ext["allowed_targets"])
		}
	}
	_, err := env.svc.Status(ctx, StatusRequest{Target: ""})
	if err == nil {
		t.Fatal("status empty target succeeded")
	}
	code, status, _ := problemCode(t, err)
	if code != problem.ProblemTypePrefix+"invalid-request" || status != 400 {
		t.Errorf("status empty target problem = %s/%d, want invalid-request/400", code, status)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("BranchHead calls for empty target = %d, want 0", calls)
	}
	if _, found, err := env.svc.store.targetByKey(env.db, env.repo, ""); err != nil || found {
		t.Errorf("empty target record created: found=%v err=%v", found, err)
	}
}
