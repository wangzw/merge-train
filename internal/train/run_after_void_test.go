package train

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
)

func (e *runFollowupEnv) seedVoidedSegmentAt(branch, head string, checkPR *int, ended time.Time) segmentRow {
	e.t.Helper()
	endedCopy := ended
	return e.seedSegment(branch, head, "segment", "voided", checkPR, func(row *segmentRow) {
		row.AcceptedAt = ended.Add(-2 * time.Minute)
		row.Ended = &endedCopy
	})
}

func (e *runFollowupEnv) runEventsOfType(target, typ string) []Event {
	e.t.Helper()
	events, err := e.st.eventsAfter(e.db, e.repo, target, 0, 0, 0)
	if err != nil {
		e.t.Fatalf("reading events: %v", err)
	}
	out := make([]Event, 0)
	for _, event := range events {
		if event.Type == typ {
			out = append(out, event)
		}
	}
	return out
}

func (e *runFollowupEnv) cancelRunActions(segmentID int64) []actionRow {
	e.t.Helper()
	out := make([]actionRow, 0)
	for _, row := range e.actions() {
		if row.Kind != actionKindCancelRun {
			continue
		}
		var intent cancelRunIntent
		if err := json.Unmarshal([]byte(row.Intent), &intent); err != nil {
			continue
		}
		if segmentID == 0 || intent.SegmentID == segmentID {
			out = append(out, row)
		}
	}
	return out
}

func (e *runFollowupEnv) reconcileActions() {
	e.t.Helper()
	if err := e.act.ReconcilePending(context.Background()); err != nil {
		e.t.Fatalf("reconciling pending actions: %v", err)
	}
}

func (e *runFollowupEnv) seedRequiredUnitSuite(seg segmentRow, suiteID int64) {
	e.t.Helper()
	e.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	e.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: suiteID*10 + 1, Name: "unit", AppID: 1, Status: "completed", Conclusion: "success",
		CheckSuiteID: suiteID, HeadSHA: seg.Head,
	})
}

func voidLookupRun(id int64, event, head, branch string, suiteID int64, attempt int, status, conclusion string, started, updated time.Time) github.WorkflowRun {
	return github.WorkflowRun{
		ID: id, Name: "ci", Event: event, Status: status, Conclusion: conclusion,
		HeadSHA: head, HeadBranch: branch, CheckSuiteID: suiteID, RunAttempt: attempt,
		StartedAt: started, UpdatedAt: updated,
		URL: fmt.Sprintf("https://example.test/runs/%d/%d", id, attempt),
	}
}

func insertCloseCheckRequestAction(t *testing.T, env *runFollowupEnv, seg segmentRow, number int, created time.Time) {
	t.Helper()
	intent := actionIntent{
		Kind: actionKindCloseCheckRequest, Target: seg.Target, SegmentID: seg.ID,
		Number: number, Branch: seg.Branch, Head: seg.Head,
	}
	raw, err := json.Marshal(intent)
	if err != nil {
		t.Fatalf("encoding close_check_request intent: %v", err)
	}
	if _, err := env.st.insertAction(env.db, actionRow{
		Repo: env.repo, Target: seg.Target, Kind: actionKindCloseCheckRequest,
		Intent: string(raw), Status: string(actionPending), Created: created,
	}); err != nil {
		t.Fatalf("inserting close_check_request action: %v", err)
	}
}

// TestRunAfterVoidLookupCancelsNewRuns checks voided segments find runs that appear after the void and queue one cancel_run action for each.
func TestRunAfterVoidLookupCancelsNewRuns(t *testing.T) {
	t.Run("new pull request run is recorded and cancelled", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		pr := 11
		branch := "train/main/after-void"
		head := "head-after-void"
		ended := supportTestTime.Add(-time.Minute)
		seg := env.seedVoidedSegmentAt(branch, head, &pr, ended)
		started := supportTestTime.Add(-30 * time.Second)
		run := voidLookupRun(9401, "pull_request", head, branch, 8101, 1, "in_progress", "", started, started)
		env.seedRequiredUnitSuite(seg, 8101)
		env.gh.setWorkflowRuns(run)

		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}

		calls := env.client.workflowRunsCallsSnapshot()
		if len(calls) != 1 {
			t.Fatalf("WorkflowRuns calls = %+v, want 1", calls)
		}
		if calls[0].SHA != head || !reflect.DeepEqual(calls[0].Filter.Events, []string{"pull_request"}) {
			t.Fatalf("WorkflowRuns call = %+v, want head %s and pull_request event", calls[0], head)
		}
		runs := env.allRuns()
		if len(runs) != 1 {
			t.Fatalf("runs = %+v, want 1", runs)
		}
		row := runs[0]
		if row.SegmentID != seg.ID || row.GitHubRunID != 9401 || row.RunAttempt != 1 || row.URL != run.URL {
			t.Fatalf("run row = %+v, want run 9401 attempt 1 for segment %d", row, seg.ID)
		}
		if row.Ended != nil || row.Verdict != checkVerdictOther || row.DemandJSON != "{}" {
			t.Fatalf("run row state = ended %v verdict %q demand %q, want open other {}", row.Ended, row.Verdict, row.DemandJSON)
		}
		if row.Started == nil || !row.Started.Equal(started) {
			t.Fatalf("run started = %v, want %v", row.Started, started)
		}
		startedEvents := env.runEventsOfType("main", "run_started")
		if len(startedEvents) != 1 || startedEvents[0].RunID != 9401 || startedEvents[0].SegmentID != seg.ID {
			t.Fatalf("run_started events = %+v, want one for 9401 on segment %d", startedEvents, seg.ID)
		}
		actions := env.cancelRunActions(seg.ID)
		if len(actions) != 1 {
			t.Fatalf("cancel_run actions = %+v, want 1", actions)
		}
		var intent cancelRunIntent
		if err := json.Unmarshal([]byte(actions[0].Intent), &intent); err != nil {
			t.Fatalf("decoding cancel_run intent %q: %v", actions[0].Intent, err)
		}
		if intent.RunID != 9401 || intent.SegmentID != seg.ID {
			t.Fatalf("cancel_run intent = %+v, want run 9401 segment %d", intent, seg.ID)
		}
		if (actions[0].Status != string(actionPending) && actions[0].Status != string(actionDone)) ||
			actions[0].Target != "main" || !actions[0].Created.Equal(supportTestTime) {
			t.Fatalf("cancel_run action = %+v, want pending or done on main created %v", actions[0], supportTestTime)
		}
		if infos := followupLogCount(env.logs, "INFO", "train run follow-up"); infos != 1 {
			t.Fatalf("follow-up INFO count = %d, want 1; logs:\n%s", infos, env.logs.String())
		}
		for _, line := range lockedBufferLines(env.logs) {
			if strings.Contains(line, "train run follow-up") {
				for _, want := range []string{fmt.Sprintf("segment_id=%d", seg.ID), "run_id=9401"} {
					if !strings.Contains(line, want) {
						t.Fatalf("INFO %q lacks %s", line, want)
					}
				}
			}
		}
		env.reconcileActions()
		if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9401 {
			t.Fatalf("CancelRun calls = %v, want [9401]", calls)
		}
	})

	t.Run("cancelled while check request is created", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		branch := "train/main/half-created"
		head := "head-half-created"
		ended := supportTestTime.Add(-time.Minute)
		seg := env.seedVoidedSegmentAt(branch, head, nil, ended)
		insertCloseCheckRequestAction(t, env, seg, 45, ended)
		started := supportTestTime.Add(-30 * time.Second)
		env.seedRequiredUnitSuite(seg, 8102)
		env.gh.setWorkflowRuns(voidLookupRun(9402, "pull_request", head, branch, 8102, 1, "in_progress", "", started, started))

		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		runs := env.allRuns()
		if len(runs) != 1 || runs[0].GitHubRunID != 9402 {
			t.Fatalf("runs = %+v, want one run 9402", runs)
		}
		if events := env.runEventsOfType("main", "run_started"); len(events) != 1 {
			t.Fatalf("run_started events = %+v, want 1", events)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 1 {
			t.Fatalf("cancel_run actions = %+v, want 1", actions)
		}
		env.reconcileActions()
		if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9402 {
			t.Fatalf("CancelRun calls = %v, want [9402]", calls)
		}
	})

	t.Run("rerun attempt appearing after cancel is cancelled once", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		pr := 5
		branch := "train/main/rerun-after-void"
		head := "head-rerun-after-void"
		seg := env.seedSegment(branch, head, "segment", "checking", &pr, nil)
		endedAt := supportTestTime.Add(-time.Minute)
		env.seedRun(seg.ID, runRow{
			GitHubRunID: 9403,
			RunAttempt:  1,
			Started:     supportTimePtr(supportTestTime.Add(-3 * time.Minute)),
			Ended:       &endedAt,
			Verdict:     checkVerdictFailed,
			Conclusion:  "failure",
		})
		if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "test void", RequestedBy: "tester"}); err != nil {
			t.Fatalf("Cancel() error = %v", err)
		}
		started := supportTestTime.Add(-30 * time.Second)
		env.seedRequiredUnitSuite(seg, 8103)
		env.gh.setWorkflowRuns(voidLookupRun(9403, "pull_request", head, branch, 8103, 2, "in_progress", "", started, started))

		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("first runRound() error = %v", err)
		}
		runs := env.allRuns()
		if len(runs) != 2 {
			t.Fatalf("runs = %+v, want attempt 1 and attempt 2 rows", runs)
		}
		var attempt2 runRow
		for _, row := range runs {
			if row.RunAttempt == 2 {
				attempt2 = row
			}
		}
		if attempt2.ID == 0 || attempt2.GitHubRunID != 9403 || attempt2.SegmentID != seg.ID {
			t.Fatalf("attempt 2 row = %+v, want run 9403 on segment %d", attempt2, seg.ID)
		}
		startedEvents := env.runEventsOfType("main", "run_started")
		if len(startedEvents) != 1 || startedEvents[0].RunID != 9403 {
			t.Fatalf("run_started events = %+v, want one for 9403", startedEvents)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 1 {
			t.Fatalf("cancel_run actions = %+v, want 1", actions)
		}
		env.reconcileActions()
		if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9403 {
			t.Fatalf("CancelRun calls after first round = %v, want [9403]", calls)
		}
		env.clk.Advance(time.Minute)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("second runRound() error = %v", err)
		}
		env.reconcileActions()
		if actions := env.cancelRunActions(seg.ID); len(actions) != 1 {
			t.Fatalf("cancel_run actions after second round = %+v, want still 1", actions)
		}
		if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9403 {
			t.Fatalf("CancelRun calls after second round = %v, want still [9403]", calls)
		}
	})

	t.Run("rerun after void with completed old cancel queues new cancel", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		pr := 6
		branch := "train/main/rerun-open-attempt"
		head := "head-rerun-open-attempt"
		seg := env.seedSegment(branch, head, "segment", "checking", &pr, nil)
		oldStarted := supportTestTime.Add(-3 * time.Minute)
		env.seedRun(seg.ID, runRow{
			GitHubRunID: 9404,
			RunAttempt:  1,
			Started:     supportTimePtr(oldStarted),
		})
		if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "test void", RequestedBy: "tester"}); err != nil {
			t.Fatalf("Cancel() error = %v", err)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 1 {
			t.Fatalf("cancel_run actions after Cancel = %+v, want 1", actions)
		}
		env.seedRequiredUnitSuite(seg, 8104)
		oldRun := voidLookupRun(9404, "pull_request", head, branch, 8104, 1, "in_progress", "", oldStarted, oldStarted)
		env.gh.setWorkflowRuns(oldRun)
		env.client.setAttempt(9404, 1, followupAttemptRun(9404, 1, "in_progress", "", oldStarted, oldStarted, ""))
		env.reconcileActions()
		actions := env.cancelRunActions(seg.ID)
		if len(actions) != 1 || actions[0].Status != string(actionDone) {
			t.Fatalf("cancel_run actions after old cancel completes = %+v, want one done", actions)
		}
		if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9404 {
			t.Fatalf("CancelRun calls after old cancel = %v, want [9404]", calls)
		}

		started := supportTestTime.Add(-30 * time.Second)
		env.gh.setWorkflowRuns(voidLookupRun(9404, "pull_request", head, branch, 8104, 2, "in_progress", "", started, started))
		env.client.setAttempt(9404, 2, followupAttemptRun(9404, 2, "in_progress", "", started, started, ""))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		runs := env.allRuns()
		if len(runs) != 2 {
			t.Fatalf("runs = %+v, want attempt 1 and attempt 2 rows", runs)
		}
		startedEvents := env.runEventsOfType("main", "run_started")
		if len(startedEvents) != 1 || startedEvents[0].RunID != 9404 {
			t.Fatalf("run_started events = %+v, want one for 9404", startedEvents)
		}
		actions = env.cancelRunActions(seg.ID)
		if len(actions) != 2 {
			t.Fatalf("cancel_run actions after attempt 2 = %+v, want 2", actions)
		}
		var intent cancelRunIntent
		if err := json.Unmarshal([]byte(actions[1].Intent), &intent); err != nil {
			t.Fatalf("decoding new cancel_run intent %q: %v", actions[1].Intent, err)
		}
		if intent.RunID != 9404 || intent.SegmentID != seg.ID {
			t.Fatalf("new cancel_run intent = %+v, want run 9404 segment %d", intent, seg.ID)
		}
		if actions[1].Status != string(actionPending) && actions[1].Status != string(actionDone) {
			t.Fatalf("new cancel_run status = %q, want pending or done", actions[1].Status)
		}
		env.reconcileActions()
		if calls := env.client.cancelledRunCalls(); len(calls) != 2 || calls[0] != 9404 || calls[1] != 9404 {
			t.Fatalf("CancelRun calls after attempt 2 = %v, want [9404 9404]", calls)
		}
		env.clk.Advance(time.Minute)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("second runRound() error = %v", err)
		}
		env.reconcileActions()
		if actions := env.cancelRunActions(seg.ID); len(actions) != 2 {
			t.Fatalf("cancel_run actions after second round = %+v, want still 2", actions)
		}
		if calls := env.client.cancelledRunCalls(); len(calls) != 2 || calls[0] != 9404 || calls[1] != 9404 {
			t.Fatalf("CancelRun calls after second round = %v, want still [9404 9404]", calls)
		}
	})

	t.Run("failed cancel action allows new action", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		pr := 9
		branch := "train/main/failed-cancel-action"
		head := "head-failed-cancel-action"
		seg := env.seedVoidedSegmentAt(branch, head, &pr, supportTestTime.Add(-time.Minute))
		intent, err := json.Marshal(cancelRunIntent{RunID: 9407, SegmentID: seg.ID})
		if err != nil {
			t.Fatalf("encoding cancel_run intent: %v", err)
		}
		if _, err := env.st.insertAction(env.db, actionRow{
			Repo: env.repo, Target: "main", Kind: actionKindCancelRun,
			Intent: string(intent), Status: string(actionFailed), Created: supportTestTime,
		}); err != nil {
			t.Fatalf("inserting failed cancel_run action: %v", err)
		}
		started := supportTestTime.Add(-30 * time.Second)
		env.seedRequiredUnitSuite(seg, 8107)
		env.gh.setWorkflowRuns(voidLookupRun(9407, "pull_request", head, branch, 8107, 1, "in_progress", "", started, started))

		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		runs := env.allRuns()
		if len(runs) != 1 || runs[0].GitHubRunID != 9407 {
			t.Fatalf("runs = %+v, want one run 9407", runs)
		}
		actions := env.cancelRunActions(seg.ID)
		if len(actions) != 2 {
			t.Fatalf("cancel_run actions = %+v, want failed action plus a new one", actions)
		}
		if actions[1].Status != string(actionPending) && actions[1].Status != string(actionDone) {
			t.Fatalf("new cancel_run status = %q, want pending or done", actions[1].Status)
		}
		env.reconcileActions()
		if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9407 {
			t.Fatalf("CancelRun calls = %v, want [9407]", calls)
		}
	})

	t.Run("existing pending cancel action suppresses new action", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		pr := 7
		branch := "train/main/pending-cancel-action"
		head := "head-pending-cancel-action"
		seg := env.seedVoidedSegmentAt(branch, head, &pr, supportTestTime.Add(-time.Minute))
		intent, err := json.Marshal(cancelRunIntent{RunID: 9405, SegmentID: seg.ID})
		if err != nil {
			t.Fatalf("encoding cancel_run intent: %v", err)
		}
		if _, err := env.st.insertAction(env.db, actionRow{
			Repo: env.repo, Target: "main", Kind: actionKindCancelRun,
			Intent: string(intent), Status: string(actionPending), Created: supportTestTime,
		}); err != nil {
			t.Fatalf("inserting pending cancel_run action: %v", err)
		}
		started := supportTestTime.Add(-30 * time.Second)
		env.seedRequiredUnitSuite(seg, 8105)
		env.gh.setWorkflowRuns(voidLookupRun(9405, "pull_request", head, branch, 8105, 1, "in_progress", "", started, started))

		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		runs := env.allRuns()
		if len(runs) != 1 || runs[0].GitHubRunID != 9405 {
			t.Fatalf("runs = %+v, want one run 9405", runs)
		}
		if events := env.runEventsOfType("main", "run_started"); len(events) != 1 || events[0].RunID != 9405 {
			t.Fatalf("run_started events = %+v, want one for 9405", events)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 1 {
			t.Fatalf("cancel_run actions = %+v, want still 1", actions)
		}
		env.reconcileActions()
		if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9405 {
			t.Fatalf("CancelRun calls = %v, want [9405]", calls)
		}
	})
}

// TestRunAfterVoidLookupContinuesAfterEmptyRound checks an empty lookup is rescheduled at the lookup interval and a run appearing in the next round is recorded and cancelled.
func TestRunAfterVoidLookupContinuesAfterEmptyRound(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 41
	branch := "train/main/lookup-next-round"
	head := "head-lookup-next-round"
	seg := env.seedVoidedSegmentAt(branch, head, &pr, supportTestTime)
	env.seedRequiredUnitSuite(seg, 8401)

	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("first runRound() error = %v", err)
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 1 {
		t.Fatalf("WorkflowRuns calls after first round = %d, want 1", calls)
	}
	if runs := env.allRuns(); len(runs) != 0 {
		t.Fatalf("runs after empty first round = %+v, want none", runs)
	}
	if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
		t.Fatalf("cancel_run actions after empty first round = %+v, want none", actions)
	}

	env.clk.Advance(20 * time.Second)
	started := env.clk.Now()
	env.gh.setWorkflowRuns(voidLookupRun(9423, "pull_request", head, branch, 8401, 1, "in_progress", "", started, started))
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound before lookup interval: %v", err)
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 1 {
		t.Fatalf("WorkflowRuns calls before lookup interval = %d, want still 1", calls)
	}
	if runs := env.allRuns(); len(runs) != 0 {
		t.Fatalf("runs before lookup interval = %+v, want none", runs)
	}

	env.clk.Advance(40 * time.Second)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("second lookup runRound() error = %v", err)
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 2 {
		t.Fatalf("WorkflowRuns calls after lookup interval = %d, want 2", calls)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].GitHubRunID != 9423 || runs[0].SegmentID != seg.ID {
		t.Fatalf("runs after lookup interval = %+v, want one 9423 for segment %d", runs, seg.ID)
	}
	startedEvents := env.runEventsOfType("main", "run_started")
	if len(startedEvents) != 1 || startedEvents[0].RunID != 9423 {
		t.Fatalf("run_started events = %+v, want one for 9423", startedEvents)
	}
	actions := env.cancelRunActions(seg.ID)
	if len(actions) != 1 {
		t.Fatalf("cancel_run actions = %+v, want 1", actions)
	}
	env.reconcileActions()
	if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9423 {
		t.Fatalf("CancelRun calls = %v, want [9423]", calls)
	}
}

// TestRunAfterVoidLookupFindsLaterAttempt checks a voided segment lookup remains active after finding attempt 1, records a later attempt in the next round and queues a new cancel after the earlier cancel completed.
func TestRunAfterVoidLookupFindsLaterAttempt(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 42
	branch := "train/main/lookup-later-attempt"
	head := "head-lookup-later-attempt"
	seg := env.seedVoidedSegmentAt(branch, head, &pr, supportTestTime)
	env.seedRequiredUnitSuite(seg, 8402)
	started1 := supportTestTime.Add(-30 * time.Second)
	env.gh.setWorkflowRuns(voidLookupRun(9424, "pull_request", head, branch, 8402, 1, "in_progress", "", started1, started1))
	env.client.setAttempt(9424, 1, followupAttemptRun(9424, 1, "in_progress", "", started1, started1, ""))

	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("first runRound() error = %v", err)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].RunAttempt != 1 {
		t.Fatalf("runs after first round = %+v, want attempt 1 only", runs)
	}
	if events := env.runEventsOfType("main", "run_started"); len(events) != 1 {
		t.Fatalf("run_started events after first round = %+v, want 1", events)
	}
	if actions := env.cancelRunActions(seg.ID); len(actions) != 1 {
		t.Fatalf("cancel_run actions after first round = %+v, want 1", actions)
	}
	env.reconcileActions()
	if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9424 {
		t.Fatalf("CancelRun calls after first round = %v, want [9424]", calls)
	}

	env.clk.Advance(time.Minute)
	started2 := env.clk.Now()
	env.gh.setWorkflowRuns(voidLookupRun(9424, "pull_request", head, branch, 8402, 2, "in_progress", "", started2, started2))
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("second runRound() error = %v", err)
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 2 {
		t.Fatalf("WorkflowRuns calls after second round = %d, want 2", calls)
	}
	runs = env.allRuns()
	if len(runs) != 2 {
		t.Fatalf("runs after second round = %+v, want attempts 1 and 2", runs)
	}
	attempts := map[int]bool{}
	for _, row := range runs {
		if row.GitHubRunID != 9424 || row.SegmentID != seg.ID {
			t.Fatalf("run row = %+v, want run 9424 for segment %d", row, seg.ID)
		}
		attempts[row.RunAttempt] = true
	}
	if !attempts[1] || !attempts[2] {
		t.Fatalf("run attempts = %v, want 1 and 2", attempts)
	}
	startedEvents := env.runEventsOfType("main", "run_started")
	if len(startedEvents) != 2 || startedEvents[0].RunID != 9424 || startedEvents[1].RunID != 9424 {
		t.Fatalf("run_started events = %+v, want two for 9424", startedEvents)
	}
	actions := env.cancelRunActions(seg.ID)
	if len(actions) != 2 {
		t.Fatalf("cancel_run actions after second round = %+v, want 2", actions)
	}
	var intent cancelRunIntent
	if err := json.Unmarshal([]byte(actions[1].Intent), &intent); err != nil {
		t.Fatalf("decoding second cancel_run intent %q: %v", actions[1].Intent, err)
	}
	if intent.RunID != 9424 || intent.SegmentID != seg.ID {
		t.Fatalf("second cancel_run intent = %+v, want run 9424 segment %d", intent, seg.ID)
	}
	env.reconcileActions()
	if calls := env.client.cancelledRunCalls(); len(calls) != 2 || calls[0] != 9424 || calls[1] != 9424 {
		t.Fatalf("CancelRun calls = %v, want [9424 9424]", calls)
	}
}

// TestRunAfterVoidLookupFiltersRuns checks non-required suites, push runs, other-branch runs, finished runs, newer segments and running-nowhere segments are not cancelled.
func TestRunAfterVoidLookupFiltersRuns(t *testing.T) {
	started := supportTestTime.Add(-30 * time.Second)
	base := func(t *testing.T, branch, head string) (*runFollowupEnv, segmentRow) {
		t.Helper()
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		pr := 21
		seg := env.seedVoidedSegmentAt(branch, head, &pr, supportTestTime.Add(-time.Minute))
		return env, seg
	}
	t.Run("suite lacks required check", func(t *testing.T) {
		env, seg := base(t, "train/main/filter-suite", "head-filter-suite")
		env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
		env.gh.setCheckRuns(seg.Head, github.CheckRun{
			ID: 8211, Name: "other", AppID: 1, Status: "completed", Conclusion: "success",
			CheckSuiteID: 8210, HeadSHA: seg.Head,
		})
		env.gh.setWorkflowRuns(voidLookupRun(9411, "pull_request", seg.Head, seg.Branch, 8210, 1, "in_progress", "", started, started))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		if calls := env.client.workflowRunsCallsSnapshot(); len(calls) != 1 {
			t.Fatalf("WorkflowRuns calls = %d, want 1", len(calls))
		}
		if runs := env.allRuns(); len(runs) != 0 {
			t.Fatalf("runs = %+v, want none", runs)
		}
		if events := env.runEventsOfType("main", "run_started"); len(events) != 0 {
			t.Fatalf("run_started events = %+v, want none", events)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
			t.Fatalf("cancel_run actions = %+v, want none", actions)
		}
	})

	t.Run("target push run ignored", func(t *testing.T) {
		env, seg := base(t, "train/main/filter-target-push", "head-filter-target-push")
		env.seedRequiredUnitSuite(seg, 8211)
		env.gh.setWorkflowRuns(voidLookupRun(9412, "push", seg.Head, "main", 8211, 1, "in_progress", "", started, started))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		calls := env.client.workflowRunsCallsSnapshot()
		if len(calls) != 1 || !reflect.DeepEqual(calls[0].Filter.Events, []string{"pull_request"}) {
			t.Fatalf("WorkflowRuns calls = %+v, want one pull_request filter", calls)
		}
		if runs := env.allRuns(); len(runs) != 0 {
			t.Fatalf("runs = %+v, want none", runs)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
			t.Fatalf("cancel_run actions = %+v, want none", actions)
		}
	})

	t.Run("segment branch push run ignored", func(t *testing.T) {
		env, seg := base(t, "train/main/filter-branch-push", "head-filter-branch-push")
		env.seedRequiredUnitSuite(seg, 8212)
		env.gh.setWorkflowRuns(voidLookupRun(9413, "push", seg.Head, seg.Branch, 8212, 1, "in_progress", "", started, started))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		if runs := env.allRuns(); len(runs) != 0 {
			t.Fatalf("runs = %+v, want none", runs)
		}
		if events := env.runEventsOfType("main", "run_started"); len(events) != 0 {
			t.Fatalf("run_started events = %+v, want none", events)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
			t.Fatalf("cancel_run actions = %+v, want none", actions)
		}
	})

	t.Run("pull request run from other branch ignored", func(t *testing.T) {
		env, seg := base(t, "train/main/filter-other-branch", "head-filter-other-branch")
		env.seedRequiredUnitSuite(seg, 8213)
		env.gh.setWorkflowRuns(voidLookupRun(9414, "pull_request", seg.Head, "feature/other", 8213, 1, "in_progress", "", started, started))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		if runs := env.allRuns(); len(runs) != 0 {
			t.Fatalf("runs = %+v, want none", runs)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
			t.Fatalf("cancel_run actions = %+v, want none", actions)
		}
	})

	t.Run("newer segment with same branch and head blocks lookup", func(t *testing.T) {
		env, seg := base(t, "train/main/filter-resubmitted", "head-filter-resubmitted")
		env.seedSegment(seg.Branch, seg.Head, "segment", "checking", nil, nil)
		env.seedRequiredUnitSuite(seg, 8214)
		env.gh.setWorkflowRuns(voidLookupRun(9415, "pull_request", seg.Head, seg.Branch, 8214, 1, "in_progress", "", started, started))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		if calls := env.client.workflowRunsCallsSnapshot(); len(calls) != 0 {
			t.Fatalf("WorkflowRuns calls = %d, want none", len(calls))
		}
		if runs := env.allRuns(); len(runs) != 0 {
			t.Fatalf("runs = %+v, want none", runs)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
			t.Fatalf("cancel_run actions = %+v, want none", actions)
		}
	})

	t.Run("resubmit between read and commit blocks insert", func(t *testing.T) {
		env, seg := base(t, "train/main/filter-race-resubmit", "head-filter-race-resubmit")
		env.seedRequiredUnitSuite(seg, 8215)
		env.gh.setWorkflowRuns(voidLookupRun(9416, "pull_request", seg.Head, seg.Branch, 8215, 1, "in_progress", "", started, started))
		var once sync.Once
		env.client.setWorkflowRunsHook(func(ctx context.Context, sha string, filter github.RunFilter) ([]github.WorkflowRun, error, bool) {
			once.Do(func() {
				env.seedSegment(seg.Branch, seg.Head, "segment", "checking", nil, nil)
			})
			return nil, nil, false
		})
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		if calls := env.client.workflowRunsCallsSnapshot(); len(calls) != 1 {
			t.Fatalf("WorkflowRuns calls = %d, want 1", len(calls))
		}
		if runs := env.allRuns(); len(runs) != 0 {
			t.Fatalf("runs = %+v, want none", runs)
		}
		if events := env.runEventsOfType("main", "run_started"); len(events) != 0 {
			t.Fatalf("run_started events = %+v, want none", events)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
			t.Fatalf("cancel_run actions = %+v, want none", actions)
		}
	})

	t.Run("finished before first lookup records nothing", func(t *testing.T) {
		env, seg := base(t, "train/main/filter-finished", "head-filter-finished")
		env.seedRequiredUnitSuite(seg, 8216)
		env.gh.setWorkflowRuns(voidLookupRun(9417, "pull_request", seg.Head, seg.Branch, 8216, 1, "completed", "success", started, supportTestTime))
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		if calls := env.client.workflowRunsCallsSnapshot(); len(calls) != 1 {
			t.Fatalf("WorkflowRuns calls = %d, want 1", len(calls))
		}
		if runs := env.allRuns(); len(runs) != 0 {
			t.Fatalf("runs = %+v, want none", runs)
		}
		if events := env.runEventsOfType("main", "run_started"); len(events) != 0 {
			t.Fatalf("run_started events = %+v, want none", events)
		}
		if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
			t.Fatalf("cancel_run actions = %+v, want none", actions)
		}
	})

	t.Run("voided accepted segment without checks is not searched", func(t *testing.T) {
		env := newRunFollowupEnv(t, nil)
		env.seedTarget(nil)
		seg := env.seedSegment("train/main/accepted-void", "head-accepted-void", "segment", "accepted", nil, nil)
		if _, err := env.svc.Cancel(context.Background(), CancelRequest{ID: seg.ID, Reason: "test void", RequestedBy: "tester"}); err != nil {
			t.Fatalf("Cancel() error = %v", err)
		}
		if got := env.segment(seg.ID); got.State != "voided" {
			t.Fatalf("segment state = %q, want voided", got.State)
		}
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound() error = %v", err)
		}
		if calls := env.client.workflowRunsCallsSnapshot(); len(calls) != 0 {
			t.Fatalf("WorkflowRuns calls = %d, want none", len(calls))
		}
		if runs := env.allRuns(); len(runs) != 0 {
			t.Fatalf("runs = %+v, want none", runs)
		}
	})
}

// TestRunAfterVoidLookupWindowLimitsQueries checks lookups stop after ten minutes and a run appearing later is not cancelled.
func TestRunAfterVoidLookupWindowLimitsQueries(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 31
	branch := "train/main/lookup-window"
	head := "head-lookup-window"
	seg := env.seedVoidedSegmentAt(branch, head, &pr, supportTestTime)
	env.seedRequiredUnitSuite(seg, 8301)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("initial runRound() error = %v", err)
	}
	const step = 20 * time.Second
	for i := 0; i < 34; i++ {
		env.clk.Advance(step)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound at step %d: %v", i, err)
		}
	}
	callsBefore := len(env.client.workflowRunsCallsSnapshot())
	if callsBefore != 11 {
		t.Fatalf("WorkflowRuns calls within ten minutes = %d, want 11", callsBefore)
	}
	started := env.clk.Now().Add(-step)
	env.gh.setWorkflowRuns(voidLookupRun(9421, "pull_request", head, branch, 8301, 1, "in_progress", "", started, started))
	env.clk.Advance(step)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound after window: %v", err)
	}
	if callsAfter := len(env.client.workflowRunsCallsSnapshot()); callsAfter != callsBefore {
		t.Fatalf("WorkflowRuns calls after window = %d, want still %d", callsAfter, callsBefore)
	}
	if runs := env.allRuns(); len(runs) != 0 {
		t.Fatalf("runs = %+v, want none", runs)
	}
	if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
		t.Fatalf("cancel_run actions = %+v, want none", actions)
	}
}

// TestRunAfterVoidLookupWindowCoversBoundary checks a run appearing after the second-to-last lookup is found by the lookup at the ten-minute boundary, and no lookup runs after it.
func TestRunAfterVoidLookupWindowCoversBoundary(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 32
	branch := "train/main/lookup-boundary"
	head := "head-lookup-boundary"
	t0 := supportTestTime
	seg := env.seedVoidedSegmentAt(branch, head, &pr, t0)
	env.seedRequiredUnitSuite(seg, 8302)

	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("initial runRound() error = %v", err)
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 1 {
		t.Fatalf("WorkflowRuns calls after initial round = %d, want 1", calls)
	}

	const step = 20 * time.Second
	for i := 0; i < 27; i++ {
		env.clk.Advance(step)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound at %v: %v", env.clk.Now().Sub(t0), err)
		}
	}
	if got := env.clk.Now().Sub(t0); got != 540*time.Second {
		t.Fatalf("clock advanced by %v, want 540s", got)
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 10 {
		t.Fatalf("WorkflowRuns calls through 540s = %d, want 10", calls)
	}

	env.clk.Advance(10 * time.Second)
	started := t0.Add(550 * time.Second)
	env.gh.setWorkflowRuns(voidLookupRun(9422, "pull_request", head, branch, 8302, 1, "in_progress", "", started, started))

	env.clk.Advance(10 * time.Second)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound at 560s: %v", err)
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 10 {
		t.Fatalf("WorkflowRuns calls at 560s = %d, want still 10 before the boundary round", calls)
	}

	env.clk.Advance(40 * time.Second)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound at 600s: %v", err)
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 11 {
		t.Fatalf("WorkflowRuns calls at 600s = %d, want 11", calls)
	}
	runs := env.allRuns()
	if len(runs) != 1 {
		t.Fatalf("runs at 600s = %+v, want 1", runs)
	}
	row := runs[0]
	if row.GitHubRunID != 9422 || row.SegmentID != seg.ID || row.RunAttempt != 1 {
		t.Fatalf("run row = %+v, want run 9422 attempt 1 for segment %d", row, seg.ID)
	}
	startedEvents := env.runEventsOfType("main", "run_started")
	if len(startedEvents) != 1 || startedEvents[0].RunID != 9422 {
		t.Fatalf("run_started events = %+v, want one for 9422", startedEvents)
	}
	if actions := env.cancelRunActions(seg.ID); len(actions) != 1 {
		t.Fatalf("cancel_run actions = %+v, want 1", actions)
	}

	for _, step := range []time.Duration{20 * time.Second, 20 * time.Second, 20 * time.Second, 60 * time.Second} {
		env.clk.Advance(step)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound after boundary at %v: %v", env.clk.Now().Sub(t0), err)
		}
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 11 {
		t.Fatalf("WorkflowRuns calls after ten minutes = %d, want still 11", calls)
	}
}

// TestRunAfterVoidLookupWindowStopsAtDeadline checks a polling phase offset does not let lookups slip past the ten-minute deadline.
func TestRunAfterVoidLookupWindowStopsAtDeadline(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 33
	branch := "train/main/lookup-deadline-offset"
	head := "head-lookup-deadline-offset"
	t0 := supportTestTime
	seg := env.seedVoidedSegmentAt(branch, head, &pr, t0)
	env.seedRequiredUnitSuite(seg, 8303)

	env.clk.Advance(10 * time.Second)
	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("initial runRound() error = %v", err)
	}
	const step = 20 * time.Second
	for i := 0; i < 27; i++ {
		env.clk.Advance(step)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound at %v: %v", env.clk.Now().Sub(t0), err)
		}
	}
	if got := env.clk.Now().Sub(t0); got != 550*time.Second {
		t.Fatalf("clock advanced by %v, want 550s", got)
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 10 {
		t.Fatalf("WorkflowRuns calls through 550s = %d, want 10", calls)
	}

	env.clk.Advance(10 * time.Second)
	started := env.clk.Now()
	env.gh.setWorkflowRuns(voidLookupRun(9425, "pull_request", head, branch, 8303, 1, "in_progress", "", started, started))
	for _, advance := range []time.Duration{10 * time.Second, 20 * time.Second, 20 * time.Second, 40 * time.Second} {
		env.clk.Advance(advance)
		if err := env.follower().runRound(context.Background()); err != nil {
			t.Fatalf("runRound at %v: %v", env.clk.Now().Sub(t0), err)
		}
	}
	if calls := len(env.client.workflowRunsCallsSnapshot()); calls != 10 {
		t.Fatalf("WorkflowRuns calls after the ten-minute window = %d, want still 10", calls)
	}
	if runs := env.allRuns(); len(runs) != 0 {
		t.Fatalf("runs after the window = %+v, want none", runs)
	}
	if events := env.runEventsOfType("main", "run_started"); len(events) != 0 {
		t.Fatalf("run_started events after the window = %+v, want none", events)
	}
	if actions := env.cancelRunActions(seg.ID); len(actions) != 0 {
		t.Fatalf("cancel_run actions after the window = %+v, want none", actions)
	}
}

// TestRunAfterVoidTickDiscardsVoidedResult checks a tick that read a new run before the segment was cancelled discards it and the next lookup round cancels the run.
func TestRunAfterVoidTickDiscardsVoidedResult(t *testing.T) {
	env := newRunFollowupEnv(t, nil)
	env.seedTarget(nil)
	pr := 12
	branch := "train/main/tick-race-void"
	head := "head-tick-race-void"
	seg := env.seedSegment(branch, head, "segment", "checking", &pr, nil)
	env.requireChecks(github.RequiredCheck{Context: "unit", AppID: 1})
	started := supportTestTime.Add(-30 * time.Second)
	env.gh.setCheckRuns(seg.Head, github.CheckRun{
		ID: 8311, Name: "unit", AppID: 1, Status: "in_progress",
		CheckSuiteID: 8310, HeadSHA: seg.Head,
	})
	tickRun := voidLookupRun(9431, "pull_request", head, branch, 8310, 1, "in_progress", "", started, started)
	tickRun.PullRequests = []int{pr}
	env.gh.setWorkflowRuns(tickRun)

	var once sync.Once
	var cancelErr error
	env.client.setRunJobsHook(func(ctx context.Context, runID int64) ([]github.Job, error, bool) {
		once.Do(func() {
			_, cancelErr = env.svc.Cancel(ctx, CancelRequest{ID: seg.ID, Reason: "cancel before tick write", RequestedBy: "tester"})
		})
		return []github.Job{}, nil, true
	})
	if err := env.pollChecks(); err != nil {
		t.Fatalf("pollChecks() error = %v", err)
	}
	if cancelErr != nil {
		t.Fatalf("Cancel() during tick read error = %v", cancelErr)
	}
	if got := env.segment(seg.ID); got.State != "voided" {
		t.Fatalf("segment state = %q, want voided", got.State)
	}
	if runs := env.allRuns(); len(runs) != 0 {
		t.Fatalf("runs after discarded tick = %+v, want none", runs)
	}
	if events := env.runEventsOfType("main", "run_started"); len(events) != 0 {
		t.Fatalf("run_started events after discarded tick = %+v, want none", events)
	}

	if err := env.follower().runRound(context.Background()); err != nil {
		t.Fatalf("runRound() error = %v", err)
	}
	runs := env.allRuns()
	if len(runs) != 1 || runs[0].GitHubRunID != 9431 {
		t.Fatalf("runs after lookup = %+v, want one 9431", runs)
	}
	if events := env.runEventsOfType("main", "run_started"); len(events) != 1 || events[0].RunID != 9431 {
		t.Fatalf("run_started events = %+v, want one for 9431", events)
	}
	if actions := env.cancelRunActions(seg.ID); len(actions) != 1 {
		t.Fatalf("cancel_run actions = %+v, want 1", actions)
	}
	env.reconcileActions()
	if calls := env.client.cancelledRunCalls(); len(calls) != 1 || calls[0] != 9431 {
		t.Fatalf("CancelRun calls = %v, want [9431]", calls)
	}
}
