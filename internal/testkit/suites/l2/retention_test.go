package l2

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

type retEventRow struct {
	ID   int64
	Type string
}

type retReportResponse struct {
	Target string `json:"target"`
	Landed []struct {
		SegmentID       int64     `json:"segment_id"`
		Base            string    `json:"base"`
		Head            string    `json:"head"`
		LandedAt        time.Time `json:"landed_at"`
		DurationSeconds int64     `json:"duration_seconds"`
	} `json:"landed"`
	Voided []json.RawMessage `json:"voided"`
	Checks struct {
		Runs   int `json:"runs"`
		Passed int `json:"passed"`
		Failed int `json:"failed"`
	} `json:"checks"`
	Rates struct {
		FirstPass               *float64 `json:"first_pass"`
		FirstPassNumerator      int64    `json:"first_pass_numerator"`
		FirstPassDenominator    int64    `json:"first_pass_denominator"`
		MedianTimeToLandSeconds int64    `json:"median_time_to_land_seconds"`
	} `json:"rates"`
	Retries       int `json:"retries"`
	UrgentInserts int `json:"urgent_inserts"`
	HasMore       struct {
		Landed    bool `json:"landed"`
		Voided    bool `json:"voided"`
		Breakages bool `json:"breakages"`
	} `json:"has_more"`
}

type retObserveReportResponse struct {
	Schema  string `json:"schema"`
	Targets []struct {
		Target string `json:"target"`
		Landed []struct {
			SegmentID int64  `json:"segment_id"`
			Base      string `json:"base"`
			Head      string `json:"head"`
		} `json:"landed"`
		Voided []json.RawMessage `json:"voided"`
	} `json:"targets"`
	Total struct {
		Landed int `json:"landed"`
	} `json:"total"`
	Errors []json.RawMessage `json:"errors"`
}

func retEventsAfter(t *testing.T, h *testkit.Harness, afterID int64) []retEventRow {
	t.Helper()
	rows, err := h.ReadOnlyDB().Query("SELECT id, type FROM events WHERE id > ? ORDER BY id", afterID)
	if err != nil {
		t.Fatalf("querying events after %d: %v", afterID, err)
	}
	defer func() { _ = rows.Close() }()
	var out []retEventRow
	for rows.Next() {
		var row retEventRow
		if err := rows.Scan(&row.ID, &row.Type); err != nil {
			t.Fatalf("scanning event row: %v", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating events after %d: %v", afterID, err)
	}
	return out
}

func retRequireTypes(t *testing.T, rows []retEventRow, want ...string) {
	t.Helper()
	if len(rows) != len(want) {
		t.Fatalf("events = %+v, want types %v", rows, want)
	}
	for i, row := range rows {
		if row.Type != want[i] {
			t.Fatalf("event %d type = %q, want %q; events=%+v", i, row.Type, want[i], rows)
		}
		if i > 0 && row.ID <= rows[i-1].ID {
			t.Fatalf("event ids not strictly increasing: %+v", rows)
		}
	}
}

func retProblemCursorExpired(t *testing.T, problem map[string]any, wantOldest, wantLatest int64) {
	t.Helper()
	if got := frStringField(t, problem, "type"); got != "urn:merge-train:cursor-expired" {
		t.Fatalf("problem type = %q, want urn:merge-train:cursor-expired; problem=%#v", got, problem)
	}
	if got := frRequireIntField(t, problem, "oldest_supported_cursor"); got != wantOldest {
		t.Fatalf("oldest_supported_cursor = %d, want %d", got, wantOldest)
	}
	if got := frRequireIntField(t, problem, "latest_cursor"); got != wantLatest {
		t.Fatalf("latest_cursor = %d, want %d", got, wantLatest)
	}
}

func retTrainReport(t *testing.T, h *testkit.Harness, target, since string) retReportResponse {
	t.Helper()
	path := frTargetPath(target, "/report")
	if since != "" {
		query := url.Values{}
		query.Set("since", since)
		path += "?" + query.Encode()
	}
	status, _, body := frDo(t, h, http.MethodGet, path, "")
	if status != http.StatusOK {
		t.Fatalf("GET train.report status = %d, body=%s", status, body)
	}
	var report retReportResponse
	if err := json.Unmarshal(body, &report); err != nil {
		t.Fatalf("decoding train.report response %s: %v", body, err)
	}
	return report
}

func retObserveChanges(t *testing.T, h *testkit.Harness, cursor int64) (int, map[string]any, []byte) {
	t.Helper()
	query := url.Values{}
	query.Set("cursor", strconv.FormatInt(cursor, 10))
	path := "/api/v1/observe/trains/main/changes?" + query.Encode()
	status, _, body := frDo(t, h, http.MethodGet, path, "")
	var document map[string]any
	if len(strings.TrimSpace(string(body))) > 0 {
		document = frDecodeMap(t, body)
	}
	return status, document, body
}

func retCount(t *testing.T, h *testkit.Harness, query string, args ...any) int64 {
	t.Helper()
	return frDBInt(t, h, query, args...)
}

// TestRetention checks retention cleanup deletions, retained active records, cursors, observe error passthrough, reports and event id growth.
func TestRetention(t *testing.T) {
	h := frStartHarness(t,
		testkit.WithConfigOverride("train.failure-timeout", "7200h"),
		testkit.WithConfigOverride("train.history-retention", "45d"),
		testkit.WithConfigOverride("train.event-retention", "45d"),
		testkit.WithConfigOverride("train.cleanup-interval", "1m"),
	)
	base := frPrepareTarget(t, h, "main")

	pausePath := frTargetPath("main", "/pause")
	resumePath := frTargetPath("main", "/resume")
	for i := 0; i < 501; i++ {
		status, _, body := frDo(t, h, http.MethodPost, pausePath, `{"reason":"retention","requested_by":"ops"}`)
		if status != http.StatusOK {
			t.Fatalf("pause cycle %d status = %d, body=%s", i, status, body)
		}
		status, _, body = frDo(t, h, http.MethodPost, resumePath, `{"requested_by":"ops"}`)
		if status != http.StatusOK {
			t.Fatalf("resume cycle %d status = %d, body=%s", i, status, body)
		}
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM events"); count <= 1000 {
		t.Fatalf("seeded events = %d, want more than 1000 to exercise cleanup batching", count)
	}

	idL, headL, prL := frCreateCheckingSegment(t, h, "main", "ret-old-landed", "train/main/ret-old-landed", base, "old-landed", nil)
	frFailSegment(t, h, "main", idL, headL, prL, 2101, 2102, 2103, 2104, "--- FAIL: TestOldLanded\n")
	frPostOK(t, h, http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/accept", idL), map[string]any{
		"reason": "old accepted failure", "requested_by": "ops",
	})
	frSeedTargetSuccess(t, h, headL, 2105, 2106)
	branchL := "train/main/ret-old-landed"
	h.GitHub().Inject(testkit.Fault{
		Endpoint: fmt.Sprintf("DELETE /repos/example/project/git/refs/heads/%s", branchL),
		Status:   http.StatusUnauthorized,
		Times:    1,
	})
	frSync(t, h, "main")
	if state := frDBState(t, h, idL); state != "landed" {
		t.Fatalf("old landed segment state = %q, want landed", state)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE kind = ? AND status = ? AND intent LIKE ?", "delete_branch", "failed", "%"+branchL+"%"); count != 1 {
		t.Fatalf("old failed delete_branch actions = %d, want 1", count)
	}

	idV, headV, prV := frCreateCheckingSegment(t, h, "main", "ret-old-voided", "train/main/ret-old-voided", headL, "old-voided", nil)
	frFailSegment(t, h, "main", idV, headV, prV, 2111, 2112, 2113, 2114, "--- FAIL: TestOldVoided\n")
	cancelView := frPostOK(t, h, http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/cancel", idV), map[string]any{
		"reason": "old cancel", "requested_by": "ops",
	})
	if got := frStringField(t, cancelView, "next_base"); got != headL {
		t.Fatalf("cancel next_base = %q, want %s", got, headL)
	}
	h.WaitIdle()
	if state := frDBState(t, h, idV); state != "voided" {
		t.Fatalf("old voided segment state = %q, want voided", state)
	}

	oldEvents := retCount(t, h, "SELECT COUNT(*) FROM events")
	oldCursor := frDBInt(t, h, "SELECT COALESCE(MAX(id), 0) FROM events")
	if oldEvents <= 1000 || oldCursor <= 1000 {
		t.Fatalf("old events count=%d max id=%d, want more than 1000", oldEvents, oldCursor)
	}
	targetCursorBefore := frDBInt(t, h, "SELECT last_cursor FROM targets WHERE target = ?", "main")
	if targetCursorBefore != oldCursor {
		t.Fatalf("target last_cursor before cleanup = %d, want %d", targetCursorBefore, oldCursor)
	}
	if status := frStatus(t, h, "main"); status.Cursor != oldCursor {
		t.Fatalf("status cursor before cleanup = %d, want %d", status.Cursor, oldCursor)
	}
	oldMaxActionID := frDBInt(t, h, "SELECT COALESCE(MAX(id), 0) FROM actions")
	if oldMaxActionID == 0 {
		t.Fatal("old actions were not recorded")
	}
	if pending := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE status = ?", "pending"); pending != 0 {
		t.Fatalf("old pending actions = %d, want 0", pending)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id IN (?, ?)", idL, idV); count != 2 {
		t.Fatalf("old runs = %d, want 2", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM check_runs WHERE segment_id IN (?, ?)", idL, idV); count != 2 {
		t.Fatalf("old check_runs = %d, want 2", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM failures WHERE segment_id IN (?, ?)", idL, idV); count != 2 {
		t.Fatalf("old failures = %d, want 2", count)
	}

	h.Clock().Advance(20 * 24 * time.Hour)
	midLandedAt := h.Clock().Now().UTC()
	idM, headM, prM := frCreateCheckingSegment(t, h, "main", "ret-mid", "train/main/ret-mid", headL, "mid", nil)
	frScriptPassedRun(t, h, headM, prM, 2121, 2122, 2123)
	frSync(t, h, "main")
	if state := frDBState(t, h, idM); state != "landed" {
		t.Fatalf("mid segment state = %q, want landed", state)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id = ?", idM); count != 1 {
		t.Fatalf("mid runs = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM check_runs WHERE segment_id = ?", idM); count != 1 {
		t.Fatalf("mid check_runs = %d, want 1", count)
	}
	midEvents := retEventsAfter(t, h, oldCursor)
	retRequireTypes(t, midEvents, "segment_accepted", "run_started", "run_finished", "segment_passed", "segment_landed")
	for _, event := range midEvents {
		if event.ID <= oldCursor {
			t.Fatalf("mid event id %d did not grow past old cursor %d", event.ID, oldCursor)
		}
	}
	lastMid := midEvents[len(midEvents)-1].ID
	if got := frDBInt(t, h, "SELECT last_cursor FROM targets WHERE target = ?", "main"); got != lastMid {
		t.Fatalf("target last_cursor after mid = %d, want %d", got, lastMid)
	}
	var midActionIDs []int64
	rows, err := h.ReadOnlyDB().Query("SELECT id FROM actions WHERE id > ? ORDER BY id", oldMaxActionID)
	if err != nil {
		t.Fatalf("listing mid actions: %v", err)
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			t.Fatalf("scanning mid action id: %v", err)
		}
		midActionIDs = append(midActionIDs, id)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("closing mid action rows: %v", err)
	}
	if len(midActionIDs) == 0 {
		t.Fatal("mid segment recorded no actions")
	}
	maxMidActionID := midActionIDs[len(midActionIDs)-1]

	h.Clock().Advance(27 * 24 * time.Hour)
	h.WaitCleanup()

	if count := retCount(t, h, "SELECT COUNT(*) FROM segments WHERE id IN (?, ?)", idL, idV); count != 0 {
		t.Fatalf("old segments retained: %d", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id IN (?, ?)", idL, idV); count != 0 {
		t.Fatalf("old runs retained: %d", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM check_runs WHERE segment_id IN (?, ?)", idL, idV); count != 0 {
		t.Fatalf("old check_runs retained: %d", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM failures WHERE segment_id IN (?, ?)", idL, idV); count != 0 {
		t.Fatalf("old failures retained: %d", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE id <= ?", oldMaxActionID); count != 0 {
		t.Fatalf("old actions retained: %d", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM events WHERE id <= ?", oldCursor); count != 0 {
		t.Fatalf("old events retained: %d", count)
	}
	if state := frDBState(t, h, idM); state != "landed" {
		t.Fatalf("mid segment state after cleanup = %q, want landed", state)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id = ?", idM); count != 1 {
		t.Fatalf("mid runs after cleanup = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM check_runs WHERE segment_id = ?", idM); count != 1 {
		t.Fatalf("mid check_runs after cleanup = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE id > ?", oldMaxActionID); int(count) != len(midActionIDs) {
		t.Fatalf("actions after cleanup = %d, want %d mid actions", count, len(midActionIDs))
	}

	retainedEvents := retEventsAfter(t, h, oldCursor)
	retRequireTypes(t, retainedEvents, "segment_accepted", "run_started", "run_finished", "segment_passed", "segment_landed")
	minRetained := retainedEvents[0].ID
	oldestSupported := minRetained - 1
	if minRetained <= oldCursor {
		t.Fatalf("retained first event id = %d, want greater than old cursor %d", minRetained, oldCursor)
	}
	if got := frDBInt(t, h, "SELECT last_cursor FROM targets WHERE target = ?", "main"); got != lastMid {
		t.Fatalf("target last_cursor after cleanup = %d, want %d", got, lastMid)
	}

	for _, since := range []string{"0", strconv.FormatInt(oldCursor-1, 10)} {
		status, _, problem := frGetEvents(t, h, "main", since)
		if status != http.StatusGone {
			t.Fatalf("train.events since=%s status = %d, want 410; problem=%v", since, status, problem)
		}
		retProblemCursorExpired(t, problem, oldestSupported, lastMid)
	}
	status, page, problem := frGetEvents(t, h, "main", strconv.FormatInt(oldestSupported, 10))
	if status != http.StatusOK {
		t.Fatalf("train.events at oldest supported cursor status = %d, problem=%v", status, problem)
	}
	if len(page.Events) != len(midEvents) || page.NextCursor != lastMid || page.HasMore {
		t.Fatalf("events at oldest supported = len %d next %d has_more %t, want %d/%d/false",
			len(page.Events), page.NextCursor, page.HasMore, len(midEvents), lastMid)
	}
	for i, event := range page.Events {
		if event.ID != retainedEvents[i].ID || event.Type != retainedEvents[i].Type {
			t.Fatalf("event %d = %d/%s, want %d/%s", i, event.ID, event.Type, retainedEvents[i].ID, retainedEvents[i].Type)
		}
	}
	status, page, problem = frGetEvents(t, h, "main", strconv.FormatInt(lastMid, 10))
	if status != http.StatusOK || len(page.Events) != 0 || page.NextCursor != lastMid || page.HasMore {
		t.Fatalf("train.events at current cursor = status %d page %+v problem %v", status, page, problem)
	}

	changesStatus, changesDoc, changesBody := retObserveChanges(t, h, oldCursor-1)
	if changesStatus != http.StatusGone {
		t.Fatalf("observe.changes expired status = %d, want 410, body=%s", changesStatus, changesBody)
	}
	retProblemCursorExpired(t, changesDoc, oldestSupported, lastMid)
	changesStatus, changesDoc, changesBody = retObserveChanges(t, h, oldestSupported)
	if changesStatus != http.StatusOK {
		t.Fatalf("observe.changes status = %d, body=%s", changesStatus, changesBody)
	}
	changeEvents, ok := changesDoc["events"].([]any)
	if !ok || len(changeEvents) != len(midEvents) {
		t.Fatalf("observe.changes events = %#v, want %d events", changesDoc["events"], len(midEvents))
	}
	if got := frRequireIntField(t, changesDoc, "next_cursor"); got != lastMid {
		t.Fatalf("observe.changes next_cursor = %d, want %d", got, lastMid)
	}

	report := retTrainReport(t, h, "main", "")
	if report.Target != "main" || len(report.Landed) != 1 {
		t.Fatalf("train.report after cleanup = %+v, want one landed segment", report)
	}
	landed := report.Landed[0]
	if landed.SegmentID != idM || landed.Base != headL || landed.Head != headM || landed.DurationSeconds != 0 || !landed.LandedAt.Equal(midLandedAt) {
		t.Fatalf("report landed entry = %+v, want segment %d base %s head %s at %s", landed, idM, headL, headM, midLandedAt)
	}
	if len(report.Voided) != 0 {
		t.Fatalf("report voided = %d, want 0", len(report.Voided))
	}
	if report.Checks.Runs != 1 || report.Checks.Passed != 1 || report.Checks.Failed != 0 {
		t.Fatalf("report checks = %+v, want runs=1 passed=1 failed=0", report.Checks)
	}
	if report.Rates.FirstPassDenominator != 1 || report.Rates.FirstPassNumerator != 1 || report.Rates.MedianTimeToLandSeconds != 0 {
		t.Fatalf("report rates = %+v, want first pass 1/1 with zero median", report.Rates)
	}
	if report.Rates.FirstPass == nil || *report.Rates.FirstPass != 1 {
		t.Fatalf("report first_pass = %v, want 1", report.Rates.FirstPass)
	}
	if report.Retries != 0 || report.UrgentInserts != 0 || report.HasMore.Landed || report.HasMore.Voided || report.HasMore.Breakages {
		t.Fatalf("report counters/has_more = retries %d urgent %d has_more %+v", report.Retries, report.UrgentInserts, report.HasMore)
	}

	observeQuery := url.Values{}
	observeQuery.Set("target", "main")
	observeQuery.Set("since", midLandedAt.Format(time.RFC3339Nano))
	observeStatus, _, observeBody := frDo(t, h, http.MethodGet, "/api/v1/observe/report?"+observeQuery.Encode(), "")
	if observeStatus != http.StatusOK {
		t.Fatalf("observe.report status = %d, body=%s", observeStatus, observeBody)
	}
	var observeReport retObserveReportResponse
	if err := json.Unmarshal(observeBody, &observeReport); err != nil {
		t.Fatalf("decoding observe.report response %s: %v", observeBody, err)
	}
	if len(observeReport.Targets) != 1 || observeReport.Targets[0].Target != "main" || len(observeReport.Targets[0].Landed) != 1 ||
		observeReport.Targets[0].Landed[0].SegmentID != idM || observeReport.Targets[0].Landed[0].Head != headM ||
		len(observeReport.Targets[0].Voided) != 0 || observeReport.Total.Landed != 1 || len(observeReport.Errors) != 0 {
		t.Fatalf("observe.report after cleanup = %+v", observeReport)
	}

	idO, headO, prO := frCreateCheckingSegment(t, h, "main", "ret-open", "train/main/ret-open", headM, "open", nil)
	frFailSegment(t, h, "main", idO, headO, prO, 2131, 2132, 2133, 2134, "--- FAIL: TestOpen\n")
	if count := retCount(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id = ?", idO); count != 1 {
		t.Fatalf("open runs = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM check_runs WHERE segment_id = ?", idO); count != 1 {
		t.Fatalf("open check_runs = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM failures WHERE segment_id = ?", idO); count != 1 {
		t.Fatalf("open failures = %d, want 1", count)
	}
	h.GitHub().Inject(testkit.Fault{
		Endpoint: "POST /repos/example/project/actions/runs/2131/rerun-failed-jobs",
		Status:   http.StatusUnprocessableEntity,
		Times:    1,
	})
	retryResponse := frPostOK(t, h, http.MethodPost, fmt.Sprintf("/api/v1/trains/segments/%d/retry", idO), map[string]any{
		"requested_by": "ops",
	})
	if state := frStringField(t, retryResponse, "state"); state != "checking" {
		t.Fatalf("retry state = %q, want checking", state)
	}
	h.WaitIdle()
	pendingActionID := frDBInt(t, h, "SELECT COALESCE(MIN(id), 0) FROM actions WHERE kind = ? AND status = ?", "rerun_failed_jobs", "pending")
	if pendingActionID == 0 {
		t.Fatal("retry did not leave a pending rerun_failed_jobs action")
	}
	openActionIDs := make([]int64, 0)
	rows, err = h.ReadOnlyDB().Query("SELECT id FROM actions WHERE id > ? ORDER BY id", maxMidActionID)
	if err != nil {
		t.Fatalf("listing open actions: %v", err)
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			t.Fatalf("scanning open action id: %v", err)
		}
		openActionIDs = append(openActionIDs, id)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("closing open action rows: %v", err)
	}
	foundPending := false
	for _, id := range openActionIDs {
		if id == pendingActionID {
			foundPending = true
		}
	}
	if !foundPending {
		t.Fatalf("pending action %d not in open actions %v", pendingActionID, openActionIDs)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE id > ? AND status = ?", maxMidActionID, "done"); count != 1 {
		t.Fatalf("open done actions = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE id > ? AND status = ?", maxMidActionID, "pending"); count != 1 {
		t.Fatalf("open pending actions = %d, want 1", count)
	}
	h.GitHub().Close()

	openEvents := retEventsAfter(t, h, lastMid)
	retRequireTypes(t, openEvents, "segment_accepted", "run_started", "run_finished", "segment_failed", "segment_retry_requested")
	for _, event := range openEvents {
		if event.ID <= lastMid {
			t.Fatalf("open event id %d did not grow past previous cursor %d", event.ID, lastMid)
		}
	}
	lastOpen := openEvents[len(openEvents)-1].ID
	if got := frDBInt(t, h, "SELECT last_cursor FROM targets WHERE target = ?", "main"); got != lastOpen {
		t.Fatalf("target last_cursor after open retry = %d, want %d", got, lastOpen)
	}
	openMin := openEvents[0].ID

	h.Clock().Advance(20 * 24 * time.Hour)
	h.WaitCleanup()

	if count := retCount(t, h, "SELECT COUNT(*) FROM segments WHERE id = ?", idM); count != 0 {
		t.Fatalf("mid segment retained after aging past retention: %d", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id = ?", idM); count != 0 {
		t.Fatalf("mid runs retained after aging: %d", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM check_runs WHERE segment_id = ?", idM); count != 0 {
		t.Fatalf("mid check_runs retained after aging: %d", count)
	}
	for _, id := range midActionIDs {
		if count := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE id = ?", id); count != 0 {
			t.Fatalf("mid action %d retained after aging: %d", id, count)
		}
	}
	for _, id := range openActionIDs {
		if count := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE id = ?", id); count != 1 {
			t.Fatalf("open action %d after mid cleanup = %d, want 1", id, count)
		}
	}
	if state := frDBState(t, h, idO); state != "checking" {
		t.Fatalf("open segment state = %q, want checking", state)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id = ?", idO); count != 1 {
		t.Fatalf("open runs after cleanup = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM check_runs WHERE segment_id = ?", idO); count != 1 {
		t.Fatalf("open check_runs after cleanup = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM failures WHERE segment_id = ?", idO); count != 1 {
		t.Fatalf("open failures after cleanup = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE id = ? AND status = ?", pendingActionID, "pending"); count != 1 {
		t.Fatalf("pending action retained = %d, want 1", count)
	}
	finalOpenEvents := retEventsAfter(t, h, lastMid)
	retRequireTypes(t, finalOpenEvents, "segment_accepted", "run_started", "run_finished", "segment_failed", "segment_retry_requested")
	if finalOpenEvents[0].ID != openMin {
		t.Fatalf("open events ids changed: got %d, want %d", finalOpenEvents[0].ID, openMin)
	}
	if got := frDBInt(t, h, "SELECT last_cursor FROM targets WHERE target = ?", "main"); got != lastOpen {
		t.Fatalf("target last_cursor after mid cleanup = %d, want %d", got, lastOpen)
	}

	h.Clock().Advance(27 * 24 * time.Hour)
	h.WaitCleanup()

	if state := frDBState(t, h, idO); state != "checking" {
		t.Fatalf("open segment state after full aging = %q, want checking", state)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM runs WHERE segment_id = ?", idO); count != 1 {
		t.Fatalf("old open runs retained = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM check_runs WHERE segment_id = ?", idO); count != 1 {
		t.Fatalf("old open check_runs retained = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM failures WHERE segment_id = ?", idO); count != 1 {
		t.Fatalf("old open failures retained = %d, want 1", count)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM events"); count != 0 {
		t.Fatalf("events after full aging = %d, want 0", count)
	}
	if remaining := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE status IN (?, ?)", "done", "failed"); remaining != 0 {
		t.Fatalf("completed actions after full aging = %d, want 0", remaining)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM actions WHERE id = ? AND status = ?", pendingActionID, "pending"); count != 1 {
		t.Fatalf("pending action after full aging = %d, want 1", count)
	}
	if total := retCount(t, h, "SELECT COUNT(*) FROM actions"); total != 1 {
		t.Fatalf("actions after full aging = %d, want only the pending action", total)
	}
	if got := frDBInt(t, h, "SELECT last_cursor FROM targets WHERE target = ?", "main"); got != lastOpen {
		t.Fatalf("target last_cursor after event cleanup = %d, want unchanged %d", got, lastOpen)
	}
	status, _, problem = frGetEvents(t, h, "main", "0")
	if status != http.StatusGone {
		t.Fatalf("train.events with no retained events status = %d, want 410; problem=%v", status, problem)
	}
	retProblemCursorExpired(t, problem, lastOpen, lastOpen)
	status, page, problem = frGetEvents(t, h, "main", strconv.FormatInt(lastOpen, 10))
	if status != http.StatusOK || len(page.Events) != 0 || page.NextCursor != lastOpen || page.HasMore {
		t.Fatalf("train.events at latest with no retained events = status %d page %+v problem %v", status, page, problem)
	}

	frPause(t, h, "main", "after cleanup")
	frResume(t, h, "main")
	newEvents := retEventsAfter(t, h, lastOpen)
	retRequireTypes(t, newEvents, "target_paused", "target_resumed")
	for _, event := range newEvents {
		if event.ID <= lastOpen {
			t.Fatalf("new event id %d did not grow past last cursor %d", event.ID, lastOpen)
		}
	}
	newCursor := newEvents[len(newEvents)-1].ID
	if got := frDBInt(t, h, "SELECT last_cursor FROM targets WHERE target = ?", "main"); got != newCursor || got <= lastOpen {
		t.Fatalf("target last_cursor after new events = %d, want %d (> %d)", got, newCursor, lastOpen)
	}
	if got := frStatus(t, h, "main").Cursor; got != newCursor {
		t.Fatalf("status cursor after new events = %d, want %d", got, newCursor)
	}
	status, page, problem = frGetEvents(t, h, "main", strconv.FormatInt(lastOpen, 10))
	if status != http.StatusOK || len(page.Events) != len(newEvents) || page.NextCursor != newCursor || page.HasMore {
		t.Fatalf("train.events after new events = status %d len %d next %d has_more %t problem %v",
			status, len(page.Events), page.NextCursor, page.HasMore, problem)
	}
}
