package train

import (
	"context"
	"errors"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

type actorTestEnv struct {
	svc  *Service
	db   *gorm.DB
	gh   *fakeGitHub
	clk  *testClock
	cfg  Config
	repo string
	now  time.Time
}

func newActorTestEnv(t *testing.T, configure func(*Config, *fakeGitHub)) *actorTestEnv {
	t.Helper()
	cfg := supportTestConfig()
	gh := newFakeGitHub()
	if configure != nil {
		configure(&cfg, gh)
	}
	clk := newTestClock(supportTestTime)
	svc, db := newSupportTestService(t, cfg, gh, clk)
	env := &actorTestEnv{svc: svc, db: db, gh: gh, clk: clk, cfg: cfg, repo: svc.repoKey(), now: supportTestTime}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	return env
}

func (e *actorTestEnv) start(t *testing.T) {
	t.Helper()
	if err := e.svc.Start(context.Background()); err != nil {
		t.Fatalf("starting service: %v", err)
	}
}

func (e *actorTestEnv) defaultActor(t *testing.T) *targetActor {
	t.Helper()
	actor, perr := e.svc.actorFor(context.Background(), e.cfg.DefaultTarget, targetAutoRegister)
	if perr != nil {
		t.Fatalf("resolving default target: %v", perr)
	}
	return actor
}

func waitForActorPending(t *testing.T, actor *targetActor, want int) {
	t.Helper()
	for {
		actor.mu.Lock()
		pending := actor.pending
		change := actor.change
		actor.mu.Unlock()
		if pending >= want {
			return
		}
		select {
		case <-change:
		case <-time.After(testHangTimeout):
			t.Fatalf("timed out waiting for actor pending %d, got %d", want, pending)
		}
	}
}

func waitForActorStopping(t *testing.T, actor *targetActor) {
	t.Helper()
	for {
		actor.mu.Lock()
		stopping := actor.stopping
		change := actor.change
		actor.mu.Unlock()
		if stopping {
			return
		}
		select {
		case <-change:
		case <-time.After(testHangTimeout):
			t.Fatal("timed out waiting for actor to begin stopping")
		}
	}
}

func goroutineFrameCount(substr string) int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), substr)
}

func problemCode(t *testing.T, err error) (string, int, problem.Extensions) {
	t.Helper()
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("error %v is not *problem.Error", err)
	}
	return perr.Type, perr.Status, perr.Ext
}

// TestActorCommitDeliversEventsAndWakesWaiters checks that a commit appends events, delivers them to watchers and wakes event waiters.
func TestActorCommitDeliversEventsAndWakesWaiters(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	actor := env.defaultActor(t)
	ctx := context.Background()

	watcher := newTestWatcher(10)
	sub, ok := actor.subscribeWatch(ctx, watcher)
	if !ok {
		t.Fatal("subscribeWatch returned false")
	}
	if sub.Target != "main" || sub.Cursor != 0 || !sub.ObservedAt.Equal(env.now) {
		t.Errorf("subscription = %+v, want target main cursor 0 observed %v", sub, env.now)
	}
	watcher2 := newTestWatcher(10)
	if _, ok := actor.subscribeWatch(ctx, watcher2); !ok {
		t.Fatal("second subscribeWatch returned false")
	}

	signal := actor.eventSignal()
	firstAt := env.now.Add(time.Second)
	result, err := actor.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
		b.Add(EventDraft{
			Type: "target_paused",
			At:   firstAt,
			Payload: TargetPausedPayload{
				Target:        "main",
				SchemaVersion: 1,
				Since:         firstAt,
				Reason:        "maintenance",
				RequestedBy:   "operator",
			},
		})
		return nil
	})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(result.Events) != 1 || result.Cursor == 0 || result.Events[0].ID != result.Cursor {
		t.Fatalf("commit result = %+v, want one event at cursor", result)
	}
	event := result.Events[0]
	if event.Type != "target_paused" || event.Target != "main" || event.SchemaVersion != 1 || event.Reason != "maintenance" {
		t.Errorf("committed event = %+v", event)
	}
	select {
	case <-signal:
	case <-time.After(testHangTimeout):
		t.Fatal("event waiter was not woken by commit")
	}
	for i, w := range []*testWatcher{watcher, watcher2} {
		events := w.snapshot()
		if len(events) != 1 || events[0].ID != event.ID || events[0].Type != "target_paused" {
			t.Errorf("watcher %d events = %+v, want delivered event", i, events)
		}
		if w.isClosed() {
			t.Errorf("watcher %d unexpectedly closed", i)
		}
	}
	row, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target row: found=%v err=%v", found, err)
	}
	if row.LastCursor != result.Cursor {
		t.Errorf("target last_cursor = %d, want %d", row.LastCursor, result.Cursor)
	}

	emptySignal := actor.eventSignal()
	emptyResult, err := actor.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
		return nil
	})
	if err != nil {
		t.Fatalf("empty commit: %v", err)
	}
	if len(emptyResult.Events) != 0 || emptyResult.Cursor != result.Cursor {
		t.Errorf("empty commit result = %+v, want no events at cursor %d", emptyResult, result.Cursor)
	}
	select {
	case <-emptySignal:
	case <-time.After(testHangTimeout):
		t.Fatal("event waiter was not woken by empty commit")
	}
}

// TestActorCommitRollbackSkipsDelivery checks that a failed commit function rolls back and delivers no events.
func TestActorCommitRollbackSkipsDelivery(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	actor := env.defaultActor(t)
	ctx := context.Background()

	watcher := newTestWatcher(10)
	if _, ok := actor.subscribeWatch(ctx, watcher); !ok {
		t.Fatal("subscribeWatch returned false")
	}
	signal := actor.eventSignal()
	before, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target before commit: found=%v err=%v", found, err)
	}

	boom := errors.New("boom")
	_, err = actor.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
		row, ok, err := env.svc.store.targetByKey(tx, env.repo, "main")
		if err != nil || !ok {
			return errors.New("missing target in transaction")
		}
		row.NextBase = "mutated"
		if err := env.svc.store.updateTarget(tx, row); err != nil {
			return err
		}
		b.Add(EventDraft{
			Type:    "target_paused",
			At:      env.now,
			Payload: TargetPausedPayload{Target: "main", SchemaVersion: 1, Since: env.now, Reason: "rollback", RequestedBy: "tester"},
		})
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("commit error = %v, want %v", err, boom)
	}
	after, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target after rollback: found=%v err=%v", found, err)
	}
	if after.NextBase != before.NextBase || after.LastCursor != before.LastCursor {
		t.Errorf("target changed after rollback: before=%+v after=%+v", before, after)
	}
	if events := watcher.snapshot(); len(events) != 0 {
		t.Errorf("watcher received %d events on rollback", len(events))
	}
	select {
	case <-signal:
		t.Fatal("event waiter was woken by failed commit")
	default:
	}
	var eventCount int64
	if err := env.db.Table("events").Count(&eventCount).Error; err != nil {
		t.Fatalf("counting events: %v", err)
	}
	if eventCount != 0 {
		t.Errorf("stored %d events on rollback, want 0", eventCount)
	}
}

// TestActorWatcherOverflowAndUnsubscribe checks that a full watcher buffer removes and closes the watcher, and that unsubscribe stops delivery.
func TestActorWatcherOverflowAndUnsubscribe(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	actor := env.defaultActor(t)
	ctx := context.Background()

	overflow := newTestWatcher(1)
	healthy := newTestWatcher(5)
	if _, ok := actor.subscribeWatch(ctx, overflow); !ok {
		t.Fatal("overflow watcher subscribe failed")
	}
	if _, ok := actor.subscribeWatch(ctx, healthy); !ok {
		t.Fatal("healthy watcher subscribe failed")
	}
	unsubscribed := newTestWatcher(5)
	if _, ok := actor.subscribeWatch(ctx, unsubscribed); !ok {
		t.Fatal("unsubscribed watcher subscribe failed")
	}
	actor.unsubscribeWatch(unsubscribed)

	addEvent := func(kind string, at time.Time) Event {
		t.Helper()
		res, err := actor.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
			b.Add(EventDraft{
				Type:    kind,
				At:      at,
				Payload: TargetPausedPayload{Target: "main", SchemaVersion: 1, Since: at, Reason: kind, RequestedBy: "tester"},
			})
			return nil
		})
		if err != nil {
			t.Fatalf("commit %s: %v", kind, err)
		}
		if len(res.Events) != 1 {
			t.Fatalf("commit %s returned %d events", kind, len(res.Events))
		}
		return res.Events[0]
	}

	first := addEvent("target_paused", env.now)
	if events := overflow.snapshot(); len(events) != 1 || events[0].ID != first.ID {
		t.Fatalf("overflow watcher after first event = %+v", events)
	}
	if overflow.isClosed() {
		t.Fatal("overflow watcher closed before overflowing")
	}

	second := addEvent("target_resumed", env.now.Add(time.Second))
	if !overflow.isClosed() {
		t.Fatal("overflow watcher was not closed after reaching its buffer")
	}
	if events := overflow.snapshot(); len(events) != 1 || events[0].ID != first.ID {
		t.Errorf("overflow watcher received more events after overflow: %+v", events)
	}
	healthyEvents := healthy.snapshot()
	if len(healthyEvents) != 2 || healthyEvents[0].ID != first.ID || healthyEvents[1].ID != second.ID {
		t.Errorf("healthy watcher events = %+v, want both events in order", healthyEvents)
	}
	if events := unsubscribed.snapshot(); len(events) != 0 {
		t.Errorf("unsubscribed watcher received %d events", len(events))
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	rejected := newTestWatcher(5)
	if _, ok := actor.subscribeWatch(canceled, rejected); ok {
		t.Fatal("subscribeWatch accepted a canceled context")
	}
	addEvent("target_paused", env.now.Add(2*time.Second))
	if events := rejected.snapshot(); len(events) != 0 {
		t.Errorf("rejected watcher received %d events", len(events))
	}
}

// TestActorSerializesConcurrentRequests checks that concurrent requests on one actor run one at a time.
func TestActorSerializesConcurrentRequests(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	actor := env.defaultActor(t)
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- actor.run(ctx, func() error {
			close(started)
			<-release
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(testHangTimeout):
		t.Fatal("first task did not start")
	}

	secondStarted := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- actor.run(ctx, func() error {
			close(secondStarted)
			return nil
		})
	}()
	waitForActorPending(t, actor, 2)
	select {
	case <-secondStarted:
		t.Fatal("second task started while first task was still running")
	default:
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first task: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second task: %v", err)
	}
	select {
	case <-secondStarted:
	default:
		t.Fatal("second task did not run after release")
	}

	var active int32
	var maxActive int32
	var count int32
	const workers = 80
	var wg sync.WaitGroup
	begin := make(chan struct{})
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-begin
			err := actor.run(ctx, func() error {
				current := atomic.AddInt32(&active, 1)
				for {
					previous := atomic.LoadInt32(&maxActive)
					if current <= previous || atomic.CompareAndSwapInt32(&maxActive, previous, current) {
						break
					}
				}
				runtime.Gosched()
				atomic.AddInt32(&count, 1)
				atomic.AddInt32(&active, -1)
				return nil
			})
			if err != nil {
				errs <- err
			}
		}()
	}
	close(begin)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent run error: %v", err)
	}
	if maxActive > 1 {
		t.Errorf("max concurrent tasks = %d, want 1", maxActive)
	}
	if count != workers {
		t.Errorf("completed tasks = %d, want %d", count, workers)
	}

	reentrantDone := make(chan error, 1)
	go func() {
		reentrantDone <- actor.run(ctx, func() error {
			_, err := actor.commit(ctx, func(tx *gorm.DB, b *eventBatch) error {
				b.Add(EventDraft{
					Type:    "target_paused",
					At:      env.now,
					Payload: TargetPausedPayload{Target: "main", SchemaVersion: 1, Since: env.now, Reason: "reentrant", RequestedBy: "tester"},
				})
				return nil
			})
			return err
		})
	}()
	select {
	case err := <-reentrantDone:
		if err != nil {
			t.Fatalf("reentrant commit: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("reentrant commit deadlocked")
	}
}

// TestServiceLifecycleStopDrainsAndClosesWaiters checks that Stop closes watchers and waiters and waits for actors to drain.
func TestServiceLifecycleStopDrainsAndClosesWaiters(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	actor := env.defaultActor(t)
	ctx := context.Background()
	watcher := newTestWatcher(10)
	if _, ok := actor.subscribeWatch(ctx, watcher); !ok {
		t.Fatal("subscribeWatch returned false")
	}
	signal := actor.eventSignal()

	taskStarted := make(chan struct{})
	taskRelease := make(chan struct{})
	taskDone := make(chan error, 1)
	go func() {
		taskDone <- actor.run(ctx, func() error {
			close(taskStarted)
			<-taskRelease
			return nil
		})
	}()
	select {
	case <-taskStarted:
	case <-time.After(testHangTimeout):
		t.Fatal("task did not start")
	}

	stopDone := make(chan error, 1)
	go func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		stopDone <- env.svc.Stop(stopCtx)
	}()
	waitForActorStopping(t, actor)
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before actor drained: %v", err)
	default:
	}
	if err := actor.run(ctx, func() error { return nil }); !errors.Is(err, errActorStopped) {
		t.Errorf("run during Stop error = %v, want errActorStopped", err)
	}
	close(taskRelease)
	if err := <-taskDone; err != nil {
		t.Fatalf("draining task: %v", err)
	}
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("Stop did not return after drain")
	}
	if !watcher.isClosed() {
		t.Error("watcher was not closed by Stop")
	}
	select {
	case <-signal:
	default:
		t.Error("event waiter was not woken by Stop")
	}
	if goroutineFrameCount("targetActor).loop") != 0 {
		t.Error("actor goroutine still running after Stop")
	}
	if goroutineFrameCount("(*Service).tickerLoop") != 0 {
		t.Error("ticker goroutine still running after Stop")
	}
	idleCtx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancel()
	if err := env.svc.Stop(idleCtx); err != nil {
		t.Errorf("second Stop: %v", err)
	}
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Errorf("WaitIdle after Stop: %v", err)
	}
}

// TestActorStopWaitsForLoopExitAndRetirement checks actor.stop returns only after the actor loop has exited and retirement tracking is clean.
func TestActorStopWaitsForLoopExitAndRetirement(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	actor := env.defaultActor(t)

	actor.mu.Lock()
	actorUnlocked := false
	unlockActor := func() {
		if !actorUnlocked {
			actorUnlocked = true
			actor.mu.Unlock()
		}
	}
	retired := make(chan struct{})
	go func() {
		env.svc.retireActor(actor)
		close(retired)
	}()
	defer func() {
		unlockActor()
		<-retired
	}()

	deadline := time.Now().Add(testHangTimeout)
	for {
		if _, ok := env.svc.actorByTarget("main"); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for actor to leave the active registry")
		}
		time.Sleep(time.Millisecond)
	}

	env.svc.mu.Lock()
	svcUnlocked := false
	unlockSvc := func() {
		if !svcUnlocked {
			svcUnlocked = true
			env.svc.mu.Unlock()
		}
	}
	defer unlockSvc()

	unlockActor()

	stopDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		stopDone <- actor.stop(ctx)
	}()

	var stopReturned bool
	var stopErr error
	loopGone := false
	deadline = time.Now().Add(testHangTimeout)
	for !stopReturned && !loopGone {
		select {
		case stopErr = <-stopDone:
			stopReturned = true
		default:
			if goroutineFrameCount("targetActor).loop") == 0 {
				loopGone = true
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for actor loop exit")
			}
			time.Sleep(time.Millisecond)
		}
	}
	if stopReturned {
		if frames := goroutineFrameCount("targetActor).loop"); frames != 0 {
			t.Fatalf("actor.stop returned while %d targetActor.loop frames remained (err=%v)", frames, stopErr)
		}
	}
	if !stopReturned && !loopGone {
		t.Fatal("expected actor loop exit or stop return")
	}

	unlockSvc()
	if !stopReturned {
		select {
		case stopErr = <-stopDone:
		case <-time.After(testHangTimeout):
			t.Fatal("actor.stop did not return after retirement finished")
		}
	}
	if stopErr != nil {
		t.Fatalf("actor.stop: %v", stopErr)
	}
	if goroutineFrameCount("targetActor).loop") != 0 {
		t.Error("targetActor.loop goroutine still running after Stop returned")
	}
	env.svc.mu.Lock()
	retiring := len(env.svc.retiring)
	env.svc.mu.Unlock()
	if retiring != 0 {
		t.Errorf("retiring actors after Stop = %d, want 0", retiring)
	}
	if _, ok := env.svc.actorByTarget("main"); ok {
		t.Error("actor still registered after retirement")
	}
}

// TestServiceLifecycleWaitIdle checks that WaitIdle waits for actor mailboxes, commits and watchers to become empty.
func TestServiceLifecycleWaitIdle(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	ctx := context.Background()
	actor := env.defaultActor(t)

	quickCtx, quickCancel := context.WithTimeout(ctx, testHangTimeout)
	defer quickCancel()
	if err := env.svc.WaitIdle(quickCtx); err != nil {
		t.Fatalf("WaitIdle on idle service: %v", err)
	}

	watcher := newTestWatcher(10)
	if _, ok := actor.subscribeWatch(ctx, watcher); !ok {
		t.Fatal("subscribeWatch returned false")
	}
	blockedCtx, blockedCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	err := env.svc.WaitIdle(blockedCtx)
	blockedCancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitIdle with active watcher error = %v, want deadline exceeded", err)
	}
	actor.unsubscribeWatch(watcher)
	quickCtx2, quickCancel2 := context.WithTimeout(ctx, testHangTimeout)
	defer quickCancel2()
	if err := env.svc.WaitIdle(quickCtx2); err != nil {
		t.Fatalf("WaitIdle after unsubscribe: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch == "main" {
			close(entered)
			<-release
			return "head-0", nil, true
		}
		return "", nil, false
	})
	tickDone := make(chan error, 1)
	go func() {
		tickDone <- env.svc.TickNow(ctx, "main")
	}()
	<-entered
	pendingCtx, pendingCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	err = env.svc.WaitIdle(pendingCtx)
	pendingCancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitIdle with pending tick error = %v, want deadline exceeded", err)
	}
	close(release)
	if err := <-tickDone; err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	finalCtx, finalCancel := context.WithTimeout(ctx, testHangTimeout)
	defer finalCancel()
	if err := env.svc.WaitIdle(finalCtx); err != nil {
		t.Fatalf("WaitIdle after tick: %v", err)
	}
}

// TestServiceStopTimeoutKeepsRunningActorsTracked checks that a timed-out Stop leaves running actors tracked and service state intact.
func TestServiceStopTimeoutKeepsRunningActorsTracked(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	actor := env.defaultActor(t)
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	taskDone := make(chan error, 1)
	go func() {
		taskDone <- actor.run(ctx, func() error {
			close(started)
			<-release
			return nil
		})
	}()
	select {
	case <-started:
	case <-time.After(testHangTimeout):
		t.Fatal("actor task did not start")
	}

	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	err := env.svc.Stop(expired)
	if err == nil {
		t.Fatal("Stop with expired context returned nil while an actor was running")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Stop error = %v, want context deadline exceeded", err)
	}
	if _, ok := env.svc.actorByTarget("main"); !ok {
		t.Error("Service.actors lost the running actor after a timed out Stop")
	}
	env.svc.mu.Lock()
	startedFlag := env.svc.started
	stoppingFlag := env.svc.stopping
	actorCount := len(env.svc.actors)
	env.svc.mu.Unlock()
	if !startedFlag || !stoppingFlag {
		t.Errorf("service state after timed out Stop: started=%v stopping=%v, want true/true", startedFlag, stoppingFlag)
	}
	if actorCount != 1 {
		t.Errorf("tracked actors after timed out Stop = %d, want 1", actorCount)
	}

	unblock()
	select {
	case err := <-taskDone:
		if err != nil {
			t.Fatalf("actor task: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("actor task did not finish after release")
	}
	select {
	case <-actor.done:
	case <-time.After(testHangTimeout):
		t.Fatal("actor did not stop after release")
	}

	fresh, cancelFresh := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelFresh()
	if err := env.svc.Stop(fresh); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	env.svc.mu.Lock()
	startedAfter := env.svc.started
	stoppingAfter := env.svc.stopping
	actorsAfter := len(env.svc.actors)
	env.svc.mu.Unlock()
	if startedAfter || stoppingAfter || actorsAfter != 0 {
		t.Errorf("state after second Stop: started=%v stopping=%v actors=%d, want false/false/0", startedAfter, stoppingAfter, actorsAfter)
	}
	if goroutineFrameCount("targetActor).loop") != 0 {
		t.Error("actor goroutine still running after second Stop")
	}
}

type lifecycleLog struct {
	mu      sync.Mutex
	entries []string
}

func (l *lifecycleLog) add(entry string) {
	l.mu.Lock()
	l.entries = append(l.entries, entry)
	l.mu.Unlock()
}

func (l *lifecycleLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.entries...)
}

type testBackgroundService struct {
	name     string
	log      *lifecycleLog
	startErr error
	stopErr  error
	start    func(context.Context) error
	stop     func(context.Context) error
	waitIdle func(context.Context) error
}

func (b *testBackgroundService) Start(ctx context.Context) error {
	if b.log != nil {
		b.log.add("start:" + b.name)
	}
	if b.start != nil {
		return b.start(ctx)
	}
	return b.startErr
}

func (b *testBackgroundService) Stop(ctx context.Context) error {
	if b.log != nil {
		b.log.add("stop:" + b.name)
	}
	if b.stop != nil {
		return b.stop(ctx)
	}
	return b.stopErr
}

func (b *testBackgroundService) WaitIdle(ctx context.Context) error {
	if b.waitIdle != nil {
		return b.waitIdle(ctx)
	}
	return nil
}

// TestServiceBackgroundExtensionsLifecycle checks that background extensions are started, stopped in order and awaited by WaitIdle.
func TestServiceBackgroundExtensionsLifecycle(t *testing.T) {
	t.Run("start and stop order", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		log := &lifecycleLog{}
		var stopChecked bool
		extA := &testBackgroundService{name: "a", log: log}
		extA.stop = func(context.Context) error {
			actor, ok := env.svc.actorByTarget("main")
			if !ok || actor == nil {
				t.Error("actor removed before extensions stopped")
				return nil
			}
			actor.mu.Lock()
			watchers := len(actor.watchers)
			actor.mu.Unlock()
			if watchers != 1 {
				t.Errorf("watchers during extension Stop = %d, want 1", watchers)
			}
			stopChecked = true
			return nil
		}
		extB := &testBackgroundService{name: "b", log: log}
		env.svc.extensions = []backgroundService{extA, extB}
		env.start(t)
		if got := log.snapshot(); !reflect.DeepEqual(got, []string{"start:a", "start:b"}) {
			t.Errorf("Start order = %v, want [start:a start:b]", got)
		}
		actor, ok := env.svc.actorByTarget("main")
		if !ok || actor == nil {
			t.Fatal("default actor missing after Start")
		}
		watcher := newTestWatcher(10)
		if _, ok := actor.subscribeWatch(context.Background(), watcher); !ok {
			t.Fatal("subscribeWatch returned false")
		}

		stopCtx, cancelStop := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelStop()
		if err := env.svc.Stop(stopCtx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if got := log.snapshot(); !reflect.DeepEqual(got, []string{"start:a", "start:b", "stop:a", "stop:b"}) {
			t.Errorf("lifecycle order = %v, want extension starts then stops in order", got)
		}
		if !stopChecked {
			t.Error("extension Stop callback did not run before actor shutdown")
		}
		if !watcher.isClosed() {
			t.Error("watcher was not closed by Stop")
		}
		if _, ok := env.svc.actorByTarget("main"); ok {
			t.Error("actor remained registered after Stop")
		}
	})

	t.Run("start failure rolls back", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		log := &lifecycleLog{}
		extA := &testBackgroundService{name: "a", log: log}
		extB := &testBackgroundService{name: "b", log: log, startErr: errors.New("start failed")}
		env.svc.extensions = []backgroundService{extA, extB}
		err := env.svc.Start(context.Background())
		if err == nil {
			t.Fatal("Start succeeded when extension Start failed")
		}
		if got := log.snapshot(); !reflect.DeepEqual(got, []string{"start:a", "start:b", "stop:a"}) {
			t.Errorf("rollback order = %v, want [start:a start:b stop:a]", got)
		}
		if _, ok := env.svc.actorByTarget("main"); ok {
			t.Error("actor remained registered after Start failure")
		}
		env.svc.mu.Lock()
		started := env.svc.started
		extStarted := env.svc.extensionsStarted
		env.svc.mu.Unlock()
		if started || extStarted {
			t.Errorf("service flags after Start failure: started=%v extensionsStarted=%v, want false/false", started, extStarted)
		}
	})
}

type waitingBackgroundService struct {
	mu          sync.Mutex
	calls       int
	busy        bool
	firstCalled chan struct{}
	firstOnce   sync.Once
	busyEntered chan struct{}
	busyOnce    sync.Once
	release     chan struct{}
	releaseOnce sync.Once
}

func newWaitingBackgroundService() *waitingBackgroundService {
	return &waitingBackgroundService{
		firstCalled: make(chan struct{}),
		busyEntered: make(chan struct{}),
		release:     make(chan struct{}),
	}
}

func (w *waitingBackgroundService) Start(context.Context) error { return nil }
func (w *waitingBackgroundService) Stop(context.Context) error  { return nil }

func (w *waitingBackgroundService) setBusy(busy bool) {
	w.mu.Lock()
	w.busy = busy
	w.mu.Unlock()
}

func (w *waitingBackgroundService) releaseWork() {
	w.releaseOnce.Do(func() { close(w.release) })
}

func (w *waitingBackgroundService) WaitIdle(ctx context.Context) error {
	w.mu.Lock()
	w.calls++
	call := w.calls
	busy := w.busy
	w.mu.Unlock()
	if call == 1 {
		w.firstOnce.Do(func() { close(w.firstCalled) })
		return nil
	}
	if busy {
		w.busyOnce.Do(func() { close(w.busyEntered) })
		select {
		case <-w.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// TestServiceWaitIdleWaitsForExtensionWorkFromActor checks that WaitIdle keeps waiting while an actor triggers busy extension work.
func TestServiceWaitIdleWaitsForExtensionWorkFromActor(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
	})
	env.start(t)
	ctx := context.Background()
	actor, ok := env.svc.actorByTarget("main")
	if !ok || actor == nil {
		t.Fatal("default actor is missing")
	}
	ext := newWaitingBackgroundService()
	env.svc.extensions = []backgroundService{ext}
	t.Cleanup(ext.releaseWork)

	blockerStarted := make(chan struct{})
	blockerRelease := make(chan struct{})
	var blockerOnce sync.Once
	releaseBlocker := func() { blockerOnce.Do(func() { close(blockerRelease) }) }
	t.Cleanup(releaseBlocker)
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
	busySet := make(chan struct{})
	activityDone := make(chan error, 1)
	go func() {
		activityDone <- actor.run(ctx, func() error {
			ext.setBusy(true)
			close(busySet)
			return nil
		})
	}()
	waitForActorPending(t, actor, 2)

	waitCtx, cancelWait := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelWait()
	idleDone := make(chan error, 1)
	go func() {
		idleDone <- env.svc.WaitIdle(waitCtx)
	}()
	select {
	case <-ext.firstCalled:
	case <-time.After(testHangTimeout):
		t.Fatal("WaitIdle did not call extension WaitIdle")
	}
	releaseBlocker()
	select {
	case <-busySet:
	case <-time.After(testHangTimeout):
		t.Fatal("actor activity task did not run")
	}

	select {
	case err := <-idleDone:
		t.Fatalf("WaitIdle returned while extension work was pending: %v", err)
	case <-ext.busyEntered:
	}
	select {
	case err := <-idleDone:
		t.Fatalf("WaitIdle returned before extension work finished: %v", err)
	default:
	}
	ext.releaseWork()
	select {
	case err := <-idleDone:
		if err != nil {
			t.Errorf("WaitIdle after extension released: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("WaitIdle did not return after extension released")
	}
	select {
	case err := <-blockerDone:
		if err != nil {
			t.Errorf("actor blocker: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("actor blocker did not finish")
	}
	select {
	case err := <-activityDone:
		if err != nil {
			t.Errorf("actor activity: %v", err)
		}
	case <-time.After(testHangTimeout):
		t.Fatal("actor activity did not finish")
	}
}
