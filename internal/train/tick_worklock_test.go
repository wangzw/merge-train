package train

import (
	"context"
	"errors"
	"testing"
	"time"
)

func waitForWorkLockWaiter(t *testing.T, svc *Service, target string, want int32) {
	t.Helper()
	lock := svc.workLock(target)
	deadline := time.Now().Add(tickReadWait)
	for lock.waiting() < want {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d work lock waiters on %s, got %d", want, target, lock.waiting())
		}
		time.Sleep(time.Millisecond)
	}
}

// TestWorkLockRefusedOnActorGoroutine checks actor tasks cannot take the target work lock and still run later tasks.
func TestWorkLockRefusedOnActorGoroutine(t *testing.T) {
	env := newActorNetworkWALEnv(t, nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)
	actor, err := env.svc.ensureActor("main")
	if err != nil {
		t.Fatalf("ensuring actor: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- actor.run(context.Background(), func() error {
			if unlock, err := actor.lockWork(context.Background()); !errors.Is(err, errWorkLockOnActor) || unlock != nil {
				return errors.New("lockWork error = " + errString(err) + ", want errWorkLockOnActor")
			}
			if unlock, ok := actor.tryLockWork(); ok || unlock != nil {
				return errors.New("tryLockWork succeeded on actor goroutine")
			}
			if ok, err := actor.tryTick(context.Background()); ok || !errors.Is(err, errWorkLockOnActor) {
				return errors.New("tryTick error = " + errString(err) + ", want errWorkLockOnActor")
			}
			if err := actor.runTick(context.Background()); !errors.Is(err, errWorkLockOnActor) {
				return errors.New("runTick error = " + errString(err) + ", want errWorkLockOnActor")
			}
			return nil
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("work lock calls on actor goroutine did not return")
	}

	next := make(chan error, 1)
	go func() {
		next <- actor.run(context.Background(), func() error { return nil })
	}()
	select {
	case err := <-next:
		if err != nil {
			t.Fatalf("later actor task: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("actor did not process a later task")
	}
	if unlock, ok := actor.tryLockWork(); !ok {
		t.Fatal("work lock unexpectedly held after refused actor calls")
	} else {
		unlock()
	}
}

func errString(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

// TestWorkLockRefusedFromRetiringActorToNewActor checks an old actor task cannot take the work lock of a newly created actor for the same target.
func TestWorkLockRefusedFromRetiringActorToNewActor(t *testing.T) {
	env := newActorNetworkWALEnv(t, nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)
	oldActor, err := env.svc.ensureActor("main")
	if err != nil {
		t.Fatalf("ensuring old actor: %v", err)
	}
	gate := make(chan struct{})
	started := make(chan struct{})
	var newActor *targetActor
	oldResult := make(chan error, 1)
	go func() {
		oldResult <- oldActor.run(context.Background(), func() error {
			close(started)
			<-gate
			if newActor == nil {
				return errors.New("new actor was not created")
			}
			if unlock, err := newActor.lockWork(context.Background()); !errors.Is(err, errWorkLockOnActor) || unlock != nil {
				return errors.New("lockWork on new actor error = " + errString(err) + ", want errWorkLockOnActor")
			}
			if err := newActor.runTick(context.Background()); !errors.Is(err, errWorkLockOnActor) {
				return errors.New("runTick on new actor error = " + errString(err) + ", want errWorkLockOnActor")
			}
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(tickReadWait):
		t.Fatal("old actor task did not start")
	}
	env.svc.retireActor(oldActor)
	newActor, err = env.svc.ensureActor("main")
	if err != nil {
		t.Fatalf("ensuring new actor: %v", err)
	}
	close(gate)
	select {
	case err := <-oldResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("old actor task did not finish")
	}
}

// TestRunTickWaitingLockBlocksWaitIdleUntilActorStops checks a waiting round keeps WaitIdle waiting and fails once its actor is stopped.
func TestRunTickWaitingLockBlocksWaitIdleUntilActorStops(t *testing.T) {
	env := newActorNetworkWALEnv(t, nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)
	env.gh.setBranch("main", "head-main")
	actor, err := env.svc.ensureActor("main")
	if err != nil {
		t.Fatalf("ensuring actor: %v", err)
	}
	unlock, ok := env.svc.workLock("main").tryLock()
	if !ok {
		t.Fatal("could not take work lock")
	}

	roundDone := make(chan error, 1)
	go func() { roundDone <- actor.runTick(context.Background()) }()
	waitForWorkLockWaiter(t, env.svc, "main", 1)

	env.svc.retireActor(actor)
	select {
	case <-actor.done:
	case <-time.After(testHangTimeout):
		t.Fatal("retired actor did not exit")
	}

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 100*time.Millisecond)
	err = env.svc.WaitIdle(waitCtx)
	cancelWait()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitIdle with waiting round error = %v, want deadline exceeded", err)
	}

	unlock()
	select {
	case err := <-roundDone:
		if !errors.Is(err, errActorStopped) {
			t.Fatalf("runTick after actor retirement error = %v, want errActorStopped", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("waiting runTick did not return after unlock")
	}
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle after unlock: %v", err)
	}
}

// TestRunTickWaitingLockCancelDoesNotRunOnRelease checks canceling a waiting runTick returns its context error and runs no tick once the lock is released.
func TestRunTickWaitingLockCancelDoesNotRunOnRelease(t *testing.T) {
	env := newActorNetworkWALEnv(t, nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)
	env.gh.setBranch("main", "head-main")
	actor, err := env.svc.ensureActor("main")
	if err != nil {
		t.Fatalf("ensuring actor: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var released bool
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch != "main" {
			return "", nil, false
		}
		select {
		case <-entered:
		default:
			close(entered)
		}
		<-release
		return "head-main", nil, true
	})
	t.Cleanup(func() {
		if !released {
			close(release)
		}
	})

	firstDone := make(chan error, 1)
	go func() { firstDone <- actor.runTick(context.Background()) }()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("first tick did not start")
	}

	waitCtx, cancelWait := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() { secondDone <- actor.runTick(waitCtx) }()
	waitForWorkLockWaiter(t, env.svc, "main", 1)
	cancelWait()
	select {
	case err := <-secondDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting runTick error = %v, want context canceled", err)
		}
	case <-time.After(tickReadWait):
		t.Fatal("waiting runTick did not return after cancel")
	}

	released = true
	close(release)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first runTick: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("first runTick did not finish")
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 1 {
		t.Fatalf("BranchHead calls after canceled waiting round = %d, want 1", calls)
	}
	if err := actor.runTick(context.Background()); err != nil {
		t.Fatalf("later runTick: %v", err)
	}
	if calls := env.gh.totalBranchHeadCalls(); calls != 2 {
		t.Fatalf("BranchHead calls after later round = %d, want 2", calls)
	}
}
