package train

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
)

const (
	submitScheduleHangTimeout   = 2 * time.Minute
	submitScheduleReturnLimit   = 2 * time.Second
	submitSchedulePollStep      = 5 * time.Millisecond
	submitScheduleFailedLogText = "train schedule after submission failed"
	submitSchedulePassCallback  = "test:submit_schedule_pass_count"
)

type submitScheduleEnv struct {
	t              *testing.T
	fixture        *submitGitFixture
	project        string
	cfg            Config
	gh             *fakeGitHub
	clk            *testClock
	logs           *captureLogHandler
	db             *gorm.DB
	svc            *Service
	actor          *targetActor
	stopped        bool
	schedulePasses atomic.Int64
}

func newSubmitScheduleEnv(t *testing.T, configure func(*Config, *fakeGitHub)) *submitScheduleEnv {
	t.Helper()
	fixture := newSubmitGitFixture(t)
	project := fixture.CloneProject()
	cfg := supportTestConfig()
	cfg.PollInterval = time.Hour
	gh := newFakeGitHub()
	if configure != nil {
		configure(&cfg, gh)
	}
	gh.setBranch("main", fixture.base)
	logs := &captureLogHandler{}
	env := &submitScheduleEnv{
		t:       t,
		fixture: fixture,
		project: project,
		cfg:     cfg,
		gh:      gh,
		clk:     newTestClock(supportTestTime),
		logs:    logs,
		db:      newStoreTestDB(t),
	}
	env.startService()
	env.installSchedulePassCounter()
	env.actor = env.registerTarget("main")
	return env
}

func (e *submitScheduleEnv) installSchedulePassCounter() {
	e.db.Callback().Query().Before("gorm:query").Register(submitSchedulePassCallback, func(queryDB *gorm.DB) {
		if queryDB.Statement.Table != "targets" {
			return
		}
		if _, ok := queryDB.Statement.Dest.(*[]targetRow); !ok {
			return
		}
		e.schedulePasses.Add(1)
	})
	e.t.Cleanup(func() { e.db.Callback().Query().Remove(submitSchedulePassCallback) })
}

func (e *submitScheduleEnv) schedulePassCount() int64 {
	return e.schedulePasses.Load()
}

func (e *submitScheduleEnv) startService() {
	e.t.Helper()
	svc, err := New(Options{
		Config:   e.cfg,
		RepoRoot: e.project,
		DB:       e.db,
		Logger:   slog.New(e.logs),
		Clock:    e.clk,
		GitHub:   e.gh,
	})
	if err != nil {
		e.t.Fatalf("creating schedule test service: %v", err)
	}
	e.svc = svc
	e.stopped = false
	if err := svc.Start(context.Background()); err != nil {
		e.t.Fatalf("starting schedule test service: %v", err)
	}
	e.t.Cleanup(func() {
		if e.stopped {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), submitScheduleHangTimeout)
		defer cancel()
		if err := e.svc.Stop(ctx); err != nil {
			e.t.Errorf("stopping schedule test service: %v", err)
		}
		e.stopped = true
	})
}

func (e *submitScheduleEnv) stopServiceWithin(limit time.Duration) error {
	e.t.Helper()
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), submitScheduleHangTimeout)
		defer cancel()
		done <- e.svc.Stop(ctx)
	}()
	select {
	case err := <-done:
		e.stopped = true
		return err
	case <-time.After(limit):
		e.t.Fatalf("Stop did not return within %s", limit)
		return nil
	}
}

func (e *submitScheduleEnv) registerTarget(target string) *targetActor {
	e.t.Helper()
	actor, perr := e.svc.actorFor(context.Background(), target, targetAutoRegister)
	if perr != nil {
		e.t.Fatalf("registering target %s: %v", target, perr)
	}
	return actor
}

func (e *submitScheduleEnv) commitBranch(base, branch, label string) string {
	e.t.Helper()
	head := e.fixture.CommitBranch(base, branch, label)
	e.gh.setBranch(branch, head)
	return head
}

func (e *submitScheduleEnv) waitIdle() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), submitScheduleHangTimeout)
	defer cancel()
	if err := e.svc.WaitIdle(ctx); err != nil {
		e.t.Fatalf("WaitIdle: %v", err)
	}
}

func (e *submitScheduleEnv) segmentRow(id int64) segmentRow {
	e.t.Helper()
	row, found, err := e.svc.store.segmentByID(e.db, id)
	if err != nil {
		e.t.Fatalf("loading segment %d: %v", id, err)
	}
	if !found {
		e.t.Fatalf("segment %d not found", id)
	}
	return row
}

func (e *submitScheduleEnv) actionsOfKind(kind string) []actionRow {
	e.t.Helper()
	var rows []actionRow
	if err := e.db.Table("actions").Where("kind = ?", kind).Order("id ASC").Find(&rows).Error; err != nil {
		e.t.Fatalf("loading %s actions: %v", kind, err)
	}
	return rows
}

func (e *submitScheduleEnv) scheduleFailedLogs() []captureLogRecord {
	var out []captureLogRecord
	for _, record := range e.logs.snapshot() {
		if record.msg == submitScheduleFailedLogText {
			out = append(out, record)
		}
	}
	return out
}

func (e *submitScheduleEnv) errorLogs() []captureLogRecord {
	var out []captureLogRecord
	for _, record := range e.logs.snapshot() {
		if record.level >= slog.LevelError {
			out = append(out, record)
		}
	}
	return out
}

func scheduleEventually(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, desc)
		}
		time.Sleep(submitSchedulePollStep)
	}
}

func requireScheduleWarn(t *testing.T, record captureLogRecord, target string, segmentID int64) {
	t.Helper()
	if record.level != slog.LevelWarn {
		t.Fatalf("schedule failure log level = %s, want WARN: %#v", record.level, record)
	}
	if got := record.attrs["target"]; got != target {
		t.Errorf("schedule failure log target = %q, want %q", got, target)
	}
	if got := record.attrs["segment_id"]; got != fmt.Sprint(segmentID) {
		t.Errorf("schedule failure log segment_id = %q, want %d", got, segmentID)
	}
	if got := record.attrs["error"]; got == "" {
		t.Errorf("schedule failure log error is empty: %#v", record)
	}
}

// TestSubmitScheduleStartsCheck checks that an accepted segment starts its check
// immediately after submission without waiting for the next poll tick.
func TestSubmitScheduleStartsCheck(t *testing.T) {
	cases := []struct {
		name string
		mode string
	}{
		{name: "normal"},
		{name: "urgent", mode: submitModeUrgent},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newSubmitScheduleEnv(t, nil)
			branch := "train/main/schedule-main"
			head := env.commitBranch(env.fixture.base, branch, "schedule-main")
			request := SubmitRequest{
				Target:      "main",
				Branch:      branch,
				Head:        head,
				Base:        env.fixture.base,
				RequestedBy: "dev",
			}
			if tc.mode == submitModeUrgent {
				request.Mode = submitModeUrgent
				request.Reason = "urgent schedule"
			}
			branchCalls := len(env.gh.branchHeadCalls())
			requiredCalls := len(env.gh.requiredChecksCalls())
			schedulePasses := env.schedulePassCount()
			resp, err := env.svc.Submit(context.Background(), request)
			if err != nil {
				t.Fatalf("Submit: %v", err)
			}
			if resp.State != "accepted" {
				t.Fatalf("submit response state = %q, want accepted", resp.State)
			}

			env.waitIdle()

			if got := len(env.gh.branchHeadCalls()) - branchCalls; got != 2 {
				t.Errorf("BranchHead calls added by submit = %d, want 2", got)
			}
			if got := len(env.gh.requiredChecksCalls()) - requiredCalls; got != 0 {
				t.Errorf("RequiredChecks calls added by submit = %d, want 0", got)
			}
			if got := env.schedulePassCount() - schedulePasses; got != 1 {
				t.Errorf("resource schedule passes = %d, want 1", got)
			}
			row := env.segmentRow(resp.SegmentID)
			if row.State != "checking" {
				t.Fatalf("segment state = %q, want checking", row.State)
			}
			if row.CheckPR == nil {
				t.Fatal("segment check_pr is nil, want a pull request number")
			}
			if got := env.gh.ensureCheckRequestCalls(); got != 1 {
				t.Errorf("EnsureCheckRequest calls = %d, want 1", got)
			}
			actions := env.actionsOfKind(actionKindCreateCheckRequest)
			if len(actions) != 1 {
				t.Errorf("create_check_request actions = %d, want 1", len(actions))
			}
		})
	}
}

type scheduleTestWatcher struct {
	mu      sync.Mutex
	handler func(Event)
	handled bool
	closed  bool
}

func (w *scheduleTestWatcher) enqueue(event Event) bool {
	w.mu.Lock()
	if w.closed || w.handled {
		w.mu.Unlock()
		return true
	}
	if event.Type != "segment_accepted" {
		w.mu.Unlock()
		return true
	}
	w.handled = true
	handler := w.handler
	w.mu.Unlock()
	if handler != nil {
		handler(event)
	}
	return false
}

func (w *scheduleTestWatcher) close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
}

func (e *submitScheduleEnv) watchAccepted(handler func(Event)) {
	e.t.Helper()
	w := &scheduleTestWatcher{handler: handler}
	if _, ok := e.actor.subscribeWatch(context.Background(), w); !ok {
		e.t.Fatal("subscribing schedule watcher failed")
	}
}

type scheduleSubmitResult struct {
	resp SubmitResponse
	err  error
}

func (e *submitScheduleEnv) waitForSegmentState(id int64, want string) segmentRow {
	e.t.Helper()
	var row segmentRow
	scheduleEventually(e.t, submitScheduleHangTimeout, fmt.Sprintf("segment %d state %s", id, want), func() bool {
		var err error
		row, _, err = e.svc.store.segmentByID(e.db, id)
		return err == nil && row.State == want
	})
	return row
}

func (e *submitScheduleEnv) statusSegment(id int64) SegmentStatus {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), submitScheduleHangTimeout)
	defer cancel()
	status, err := e.svc.Status(ctx, StatusRequest{Target: "main"})
	if err != nil {
		e.t.Fatalf("Status(main): %v", err)
	}
	for _, segment := range status.Segments {
		if segment.SegmentID == id {
			return segment
		}
	}
	e.t.Fatalf("segment %d not found in status %+v", id, status.Segments)
	return SegmentStatus{}
}

func TestSubmitScheduleHeldByScheduleMu(t *testing.T) {
	env := newSubmitScheduleEnv(t, nil)
	branch := "train/main/schedule-mu"
	head := env.commitBranch(env.fixture.base, branch, "schedule-mu")
	env.svc.scheduleMu.Lock()
	unlocked := false
	unlock := func() {
		if !unlocked {
			unlocked = true
			env.svc.scheduleMu.Unlock()
		}
	}
	defer unlock()

	resultCh := make(chan scheduleSubmitResult, 1)
	start := time.Now()
	go func() {
		resp, err := env.svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: branch, Head: head, Base: env.fixture.base, RequestedBy: "dev",
		})
		resultCh <- scheduleSubmitResult{resp: resp, err: err}
	}()
	var result scheduleSubmitResult
	select {
	case result = <-resultCh:
		if elapsed := time.Since(start); elapsed > submitScheduleReturnLimit {
			t.Fatalf("Submit took %s with scheduleMu held, want within %s", elapsed, submitScheduleReturnLimit)
		}
	case <-time.After(submitScheduleReturnLimit):
		t.Fatalf("Submit did not return within %s while scheduleMu was held", submitScheduleReturnLimit)
	}
	if result.err != nil {
		t.Fatalf("Submit: %v", result.err)
	}
	if result.resp.State != "accepted" {
		t.Fatalf("submit response state = %q, want accepted", result.resp.State)
	}
	if row := env.segmentRow(result.resp.SegmentID); row.State != "accepted" {
		t.Fatalf("segment state while scheduleMu held = %q, want accepted", row.State)
	}
	waitForActorPending(t, env.actor, 1)
	unlock()
	env.waitIdle()
	env.waitForSegmentState(result.resp.SegmentID, "checking")
}

func TestSubmitScheduleRespectsMaxConcurrentJobs(t *testing.T) {
	env := newSubmitScheduleEnv(t, func(cfg *Config, _ *fakeGitHub) {
		limit := 1
		cfg.MaxConcurrentJobs = &limit
	})
	branch1 := "train/main/schedule-cap-1"
	head1 := env.commitBranch(env.fixture.base, branch1, "schedule-cap-1")
	resp1, err := env.svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: branch1, Head: head1, Base: env.fixture.base, RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("Submit first: %v", err)
	}
	env.waitIdle()
	env.waitForSegmentState(resp1.SegmentID, "checking")

	branch2 := "train/main/schedule-cap-2"
	head2 := env.commitBranch(head1, branch2, "schedule-cap-2")
	resp2, err := env.svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: branch2, Head: head2, Base: head1, RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("Submit second: %v", err)
	}
	env.waitIdle()
	first := env.segmentRow(resp1.SegmentID)
	if first.State != "checking" {
		t.Fatalf("first segment state = %q, want checking", first.State)
	}
	second := env.segmentRow(resp2.SegmentID)
	if second.State != "accepted" {
		t.Fatalf("second segment state = %q, want accepted", second.State)
	}
	status := env.statusSegment(resp2.SegmentID)
	if status.BlockedBy != "resources" {
		t.Fatalf("second segment blocked_by = %q, want resources", status.BlockedBy)
	}
	if status.BlockedDetail == nil || *status.BlockedDetail != "pool=hosted demand=1 available=0" {
		t.Fatalf("second segment blocked_detail = %v, want pool=hosted demand=1 available=0", status.BlockedDetail)
	}
}

func TestSubmitScheduleReadFailureLogsAndRetriesOnTick(t *testing.T) {
	env := newSubmitScheduleEnv(t, nil)
	var failNext atomic.Bool
	const callbackName = "test:schedule_list_targets_failure"
	env.db.Callback().Query().Before("gorm:query").Register(callbackName, func(queryDB *gorm.DB) {
		if !failNext.Load() || queryDB.Statement.Table != "targets" {
			return
		}
		if _, ok := queryDB.Statement.Dest.(*[]targetRow); !ok {
			return
		}
		if failNext.CompareAndSwap(true, false) {
			queryDB.AddError(errors.New("injected list targets failure"))
		}
	})
	t.Cleanup(func() { env.db.Callback().Query().Remove(callbackName) })

	branch := "train/main/schedule-read"
	head := env.commitBranch(env.fixture.base, branch, "schedule-read")
	env.watchAccepted(func(Event) { failNext.Store(true) })
	resp, err := env.svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: env.fixture.base, RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	env.waitIdle()

	records := env.scheduleFailedLogs()
	if len(records) != 1 {
		t.Fatalf("schedule failure WARN records = %d, want 1: %#v", len(records), env.logs.snapshot())
	}
	requireScheduleWarn(t, records[0], "main", resp.SegmentID)
	if row := env.segmentRow(resp.SegmentID); row.State != "accepted" {
		t.Fatalf("segment state after schedule read failure = %q, want accepted", row.State)
	}

	ctx, cancel := context.WithTimeout(context.Background(), submitScheduleHangTimeout)
	defer cancel()
	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow(main): %v", err)
	}
	env.waitIdle()
	env.waitForSegmentState(resp.SegmentID, "checking")
}

func TestSubmitScheduleMailboxFullLogsWarn(t *testing.T) {
	env := newSubmitScheduleEnv(t, nil)
	branch := "train/main/schedule-full"
	head := env.commitBranch(env.fixture.base, branch, "schedule-full")
	repo := env.svc.repoKey()
	targetRow, found, err := env.svc.store.targetByKey(env.db, repo, "main")
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	targetRow.NextBase = head
	if err := env.svc.store.updateTarget(env.db, targetRow); err != nil {
		t.Fatalf("updating target: %v", err)
	}
	seg := segmentRow{
		Repo: repo, Target: "main", Branch: branch, Kind: "segment",
		Base: env.fixture.base, Head: head, RequestedBy: "dev",
		State: "accepted", AcceptedAt: supportTestTime,
	}
	if err := env.svc.store.insertSegment(env.db, &seg); err != nil {
		t.Fatalf("inserting segment: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseFn()
	if err := env.actor.submit(func() error {
		close(entered)
		<-release
		return nil
	}); err != nil {
		t.Fatalf("blocking actor: %v", err)
	}
	scheduleEventually(t, submitScheduleHangTimeout, "blocking actor task started", func() bool {
		select {
		case <-entered:
			return true
		default:
			return false
		}
	})
	for i := 0; i < actorMailboxCapacity; i++ {
		if err := env.actor.submit(func() error { return nil }); err != nil {
			t.Fatalf("filling actor mailbox at task %d: %v", i, err)
		}
	}

	returned := make(chan struct{})
	start := time.Now()
	go func() {
		env.svc.queueSchedule(context.Background(), env.actor, seg.ID)
		close(returned)
	}()
	select {
	case <-returned:
		if elapsed := time.Since(start); elapsed > submitScheduleReturnLimit {
			t.Fatalf("queueSchedule took %s with a full mailbox, want immediate return", elapsed)
		}
	case <-time.After(submitScheduleReturnLimit):
		t.Fatalf("queueSchedule did not return within %s with a full mailbox", submitScheduleReturnLimit)
	}
	records := env.scheduleFailedLogs()
	if len(records) != 1 {
		t.Fatalf("schedule failure WARN records = %d, want 1: %#v", len(records), env.logs.snapshot())
	}
	requireScheduleWarn(t, records[0], "main", seg.ID)
	if got := records[0].attrs["error"]; !strings.Contains(got, errActorMailboxFull.Error()) {
		t.Errorf("schedule failure log error = %q, want %q", got, errActorMailboxFull.Error())
	}
	if row := env.segmentRow(seg.ID); row.State != "accepted" {
		t.Fatalf("segment state after mailbox full = %q, want accepted", row.State)
	}

	releaseFn()
	env.waitIdle()
	ctx, cancel := context.WithTimeout(context.Background(), submitScheduleHangTimeout)
	defer cancel()
	if err := env.svc.TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow(main): %v", err)
	}
	env.waitIdle()
	env.waitForSegmentState(seg.ID, "checking")
}

func TestSubmitScheduleSilentWhenStopping(t *testing.T) {
	env := newSubmitScheduleEnv(t, nil)
	branch := "train/main/schedule-stop"
	head := env.commitBranch(env.fixture.base, branch, "schedule-stop")
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseFn()
	var enteredOnce sync.Once
	const callbackName = "test:submit_schedule_stopping_block"
	env.db.Callback().Query().Before("gorm:query").Register(callbackName, func(queryDB *gorm.DB) {
		if queryDB.Statement.Table != "targets" {
			return
		}
		if _, ok := queryDB.Statement.Dest.(*[]targetRow); !ok {
			return
		}
		enteredOnce.Do(func() { close(entered) })
		<-release
	})
	t.Cleanup(func() { env.db.Callback().Query().Remove(callbackName) })

	resp, err := env.svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: env.fixture.base, RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	scheduleEventually(t, submitScheduleHangTimeout, "schedule task blocked after entry", func() bool {
		select {
		case <-entered:
			return true
		default:
			return false
		}
	})

	stopDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), submitScheduleHangTimeout)
		defer cancel()
		stopDone <- env.svc.Stop(ctx)
	}()
	scheduleEventually(t, submitScheduleHangTimeout, "service stopping flag", func() bool {
		env.svc.mu.Lock()
		stopping := env.svc.stopping
		env.svc.mu.Unlock()
		return stopping
	})
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before the schedule task was released: %v", err)
	default:
	}
	releaseFn()
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
		env.stopped = true
	case <-time.After(submitScheduleReturnLimit):
		t.Fatalf("Stop did not return within %s", submitScheduleReturnLimit)
	}
	select {
	case <-env.actor.done:
	default:
		t.Fatal("actor done channel is not closed after Stop")
	}
	env.actor.mu.Lock()
	pending := env.actor.pending
	env.actor.mu.Unlock()
	if pending != 0 {
		t.Fatalf("actor pending tasks after Stop = %d, want 0", pending)
	}

	if row := env.segmentRow(resp.SegmentID); row.State != "accepted" {
		t.Fatalf("segment state after Stop = %q, want accepted", row.State)
	}
	if actions := env.actionsOfKind(actionKindCreateCheckRequest); len(actions) != 0 {
		t.Fatalf("create_check_request actions after Stop = %d, want 0", len(actions))
	}
	if errors := env.errorLogs(); len(errors) != 0 {
		t.Fatalf("ERROR logs after Stop = %#v, want none", errors)
	}
	if records := env.scheduleFailedLogs(); len(records) != 0 {
		t.Fatalf("schedule failure WARN records after Stop = %d, want 0", len(records))
	}

	env.startService()
	env.waitIdle()
	env.waitForSegmentState(resp.SegmentID, "checking")
}

func TestSubmitScheduleIgnoresDuplicateAndRejectedSubmits(t *testing.T) {
	env := newSubmitScheduleEnv(t, func(cfg *Config, _ *fakeGitHub) {
		cfg.SelfHostedLabels = []string{"linux"}
	})
	branch := "train/main/schedule-dup"
	head := env.commitBranch(env.fixture.base, branch, "schedule-dup")
	request := SubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: env.fixture.base, RequestedBy: "dev",
	}
	passes := env.schedulePassCount()
	resp, err := env.svc.Submit(context.Background(), request)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	env.waitIdle()
	if got := env.schedulePassCount() - passes; got != 1 {
		t.Fatalf("resource schedule passes after first submit = %d, want 1", got)
	}
	if row := env.segmentRow(resp.SegmentID); row.State != "accepted" {
		t.Fatalf("segment state without capacity = %q, want accepted", row.State)
	}

	env.svc.arb.UpdateSnapshot(capacitySnapshot{
		SelfHosted: map[string]runnerCapacity{"linux": {Online: 1}},
		ObservedAt: supportTestTime,
	})
	passes = env.schedulePassCount()
	replay, err := env.svc.Submit(context.Background(), request)
	if err != nil {
		t.Fatalf("idempotent Submit: %v", err)
	}
	if replay.SegmentID != resp.SegmentID || replay.State != "accepted" {
		t.Fatalf("replay response = %+v, want segment %d accepted", replay, resp.SegmentID)
	}
	env.waitIdle()
	if got := env.schedulePassCount() - passes; got != 0 {
		t.Fatalf("resource schedule passes after replay = %d, want 0", got)
	}

	rejectBranch := "train/main/schedule-reject"
	rejectHead := env.commitBranch(env.fixture.base, rejectBranch, "schedule-reject")
	passes = env.schedulePassCount()
	_, err = env.svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: rejectBranch, Head: rejectHead, Base: env.fixture.base, RequestedBy: "dev",
	})
	submitCheckProblem(t, err, http.StatusConflict, "conflict")
	env.waitIdle()
	if got := env.schedulePassCount() - passes; got != 0 {
		t.Fatalf("resource schedule passes after rejected submit = %d, want 0", got)
	}

	urgentBranch := "train/main/schedule-urgent"
	urgentHead := env.commitBranch(env.fixture.base, urgentBranch, "schedule-urgent")
	env.svc.arb.UpdateSnapshot(capacitySnapshot{
		SelfHosted: map[string]runnerCapacity{"linux": {}},
		ObservedAt: supportTestTime,
	})
	urgentRequest := SubmitRequest{
		Target: "main", Branch: urgentBranch, Head: urgentHead, Base: env.fixture.base,
		Mode: submitModeUrgent, Reason: "urgent schedule", RequestedBy: "dev",
	}
	passes = env.schedulePassCount()
	urgentResp, err := env.svc.Submit(context.Background(), urgentRequest)
	if err != nil {
		t.Fatalf("urgent Submit: %v", err)
	}
	env.waitIdle()
	if got := env.schedulePassCount() - passes; got != 1 {
		t.Fatalf("resource schedule passes after urgent submit = %d, want 1", got)
	}
	if row := env.segmentRow(urgentResp.SegmentID); row.State != "accepted" {
		t.Fatalf("urgent segment state without capacity = %q, want accepted", row.State)
	}
	passes = env.schedulePassCount()
	urgentReplay, err := env.svc.Submit(context.Background(), urgentRequest)
	if err != nil {
		t.Fatalf("urgent idempotent Submit: %v", err)
	}
	if urgentReplay.SegmentID != urgentResp.SegmentID || urgentReplay.State != "accepted" {
		t.Fatalf("urgent replay response = %+v, want segment %d accepted", urgentReplay, urgentResp.SegmentID)
	}
	env.waitIdle()
	if got := env.schedulePassCount() - passes; got != 0 {
		t.Fatalf("resource schedule passes after urgent replay = %d, want 0", got)
	}
	passes = env.schedulePassCount()
	_, err = env.svc.Submit(context.Background(), SubmitRequest{
		Target: "main", Branch: rejectBranch, Head: rejectHead, Base: strings.Repeat("0", 40),
		Mode: submitModeUrgent, Reason: "urgent reject", RequestedBy: "dev",
	})
	submitCheckProblem(t, err, http.StatusConflict, "conflict")
	env.waitIdle()
	if got := env.schedulePassCount() - passes; got != 0 {
		t.Fatalf("resource schedule passes after rejected urgent submit = %d, want 0", got)
	}

	row := env.segmentRow(urgentResp.SegmentID)
	if row.State != "accepted" || row.CheckPR != nil {
		t.Fatalf("segment after replay and rejection = %+v, want accepted without check_pr", row)
	}
	if actions := env.actionsOfKind(actionKindCreateCheckRequest); len(actions) != 0 {
		t.Fatalf("create_check_request actions = %d, want 0", len(actions))
	}
	if records := env.scheduleFailedLogs(); len(records) != 0 {
		t.Fatalf("schedule failure WARN records = %d, want 0", len(records))
	}
}

func TestSubmitScheduleSubmitCancelCycles(t *testing.T) {
	env := newSubmitScheduleEnv(t, func(cfg *Config, _ *fakeGitHub) {
		limit := 1
		cfg.MaxConcurrentJobs = &limit
	})
	branch := "train/main/schedule-cycle"
	head := env.commitBranch(env.fixture.base, branch, "schedule-cycle")
	request := SubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: env.fixture.base, RequestedBy: "dev",
	}
	for i := 0; i < 50; i++ {
		resp, err := env.svc.Submit(context.Background(), request)
		if err != nil {
			t.Fatalf("Submit cycle %d: %v", i, err)
		}
		if resp.State != "accepted" {
			t.Fatalf("Submit cycle %d state = %q, want accepted", i, resp.State)
		}
		cancelResp, err := env.svc.Cancel(context.Background(), CancelRequest{
			ID: resp.SegmentID, Reason: "cycle", RequestedBy: "dev",
		})
		if err != nil {
			t.Fatalf("Cancel cycle %d: %v", i, err)
		}
		if len(cancelResp.VoidedSegments) == 0 {
			t.Fatalf("Cancel cycle %d voided no segments", i)
		}
	}
	final, err := env.svc.Submit(context.Background(), request)
	if err != nil {
		t.Fatalf("final Submit: %v", err)
	}
	if final.State != "accepted" {
		t.Fatalf("final Submit state = %q, want accepted", final.State)
	}
	env.waitIdle()
	row := env.segmentRow(final.SegmentID)
	if row.State != "checking" {
		t.Fatalf("final segment state = %q, want checking", row.State)
	}
	if row.CheckPR == nil {
		t.Fatal("final segment check_pr is nil, want a pull request number")
	}
	for _, number := range env.gh.closedCheckRequests() {
		if number == *row.CheckPR {
			t.Fatalf("final segment check request %d was closed", number)
		}
	}
	if ref, ok := env.gh.openCheckRequest(branch); !ok || ref.Number != *row.CheckPR {
		t.Fatalf("open check request for %s = %+v (open=%v), want number %d", branch, ref, ok, *row.CheckPR)
	}
	env.svc.arb.mu.Lock()
	keys := make([]arbiterReservationKey, 0, len(env.svc.arb.reservations))
	for key := range env.svc.arb.reservations {
		keys = append(keys, key)
	}
	env.svc.arb.mu.Unlock()
	if len(keys) != 1 || keys[0].Target != "main" || keys[0].SegmentID != int(final.SegmentID) {
		t.Fatalf("arbiter reservations = %+v, want only target main segment %d", keys, final.SegmentID)
	}
}

// TestSubmitScheduleOldCloseLeavesNewCheckRequestOpen checks a late closure of a
// cancelled segment's check request does not close a new segment's reused PR.
func TestSubmitScheduleOldCloseLeavesNewCheckRequestOpen(t *testing.T) {
	env := newSubmitScheduleEnv(t, nil)
	branch := "train/main/schedule-reuse"
	head := env.commitBranch(env.fixture.base, branch, "schedule-reuse")
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseFn()
	var blockOnce atomic.Bool
	env.gh.setEnsureHook(func(ctx context.Context, req github.CheckRequest) (github.CheckRequestRef, error, bool) {
		if req.HeadBranch != branch || !blockOnce.CompareAndSwap(false, true) {
			return github.CheckRequestRef{}, nil, false
		}
		close(entered)
		select {
		case <-release:
			return github.CheckRequestRef{}, nil, false
		case <-ctx.Done():
			return github.CheckRequestRef{}, ctx.Err(), true
		}
	})

	request := SubmitRequest{
		Target: "main", Branch: branch, Head: head, Base: env.fixture.base, RequestedBy: "dev",
	}
	first, err := env.svc.Submit(context.Background(), request)
	if err != nil {
		t.Fatalf("first Submit: %v", err)
	}
	if first.State != "accepted" {
		t.Fatalf("first submit state = %q, want accepted", first.State)
	}
	scheduleEventually(t, submitScheduleHangTimeout, "first check request blocked", func() bool {
		select {
		case <-entered:
			return true
		default:
			return false
		}
	})
	if _, err := env.svc.Cancel(context.Background(), CancelRequest{
		ID: first.SegmentID, Reason: "stop", RequestedBy: "dev",
	}); err != nil {
		t.Fatalf("Cancel first segment: %v", err)
	}

	second, err := env.svc.Submit(context.Background(), request)
	if err != nil {
		t.Fatalf("second Submit: %v", err)
	}
	if second.State != "accepted" {
		t.Fatalf("second submit state = %q, want accepted", second.State)
	}
	scheduleEventually(t, submitScheduleHangTimeout, "second segment checking with create action", func() bool {
		row, found, err := env.svc.store.segmentByID(env.db, second.SegmentID)
		if err != nil || !found || row.State != "checking" {
			return false
		}
		var count int64
		if err := env.db.Table("actions").Where("kind = ?", actionKindCreateCheckRequest).Count(&count).Error; err != nil {
			return false
		}
		return count == 2
	})

	releaseFn()
	env.waitIdle()

	row := env.segmentRow(second.SegmentID)
	if row.State != "checking" || row.CheckPR == nil {
		t.Fatalf("second segment after release = %+v, want checking with check_pr", row)
	}
	ref, ok := env.gh.openCheckRequest(branch)
	if !ok || ref.Number != *row.CheckPR {
		t.Fatalf("open check request for %s = %+v (open=%v), want number %d", branch, ref, ok, *row.CheckPR)
	}
	if closed := env.gh.closedCheckRequests(); len(closed) != 0 {
		t.Fatalf("closed check requests = %v, want none for the reused pull request %d", closed, *row.CheckPR)
	}
}
