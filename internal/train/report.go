package train

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

const (
	reportDefaultLimit = 200
	reportMaxLimit     = 1000
	reportWindow       = 30 * 24 * time.Hour
)

var reportEventTypes = []string{
	"segment_accepted",
	"segment_retry_requested",
	"run_started",
	"segment_failed",
	"segment_passed",
	"segment_voided",
	"target_breakage_opened",
	"target_breakage_closed",
}

var reportFailureActions = []string{
	"retry", "accept", "cancel", "timeout", "superseded", "urgent_insert",
	"target_changed", "branch_changed", "target_missing",
}

var (
	reportLongBounds     = []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200}
	reportShortBounds    = []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800}
	reportBreakageBounds = []float64{60, 300, 600, 1800, 3600, 14400, 86400}
)

type reportCheckRunRow struct {
	ID         int64      `gorm:"column:id;primaryKey"`
	RunID      *int64     `gorm:"column:run_id"`
	SegmentID  int64      `gorm:"column:segment_id"`
	CheckRunID int64      `gorm:"column:check_run_id"`
	Name       string     `gorm:"column:name"`
	AppID      int64      `gorm:"column:app_id"`
	Conclusion string     `gorm:"column:conclusion"`
	State      string     `gorm:"column:state"`
	Started    *time.Time `gorm:"column:started"`
	Completed  *time.Time `gorm:"column:completed"`
}

type reportData struct {
	segments    []segmentRow
	runs        []runRow
	checkRuns   []reportCheckRunRow
	events      []reportEvent
	cancelRunID map[int64]bool
}

type reportEvent struct {
	ID              int64
	At              time.Time
	Type            string
	SegmentID       int64
	Kind            string
	Reason          string
	ReasonDetail    string
	AcceptedFailure bool
	Trigger         string
	Since           time.Time
	ClosedAt        time.Time
	Failing         []FailureCheck
}

type reportEventPayload struct {
	SegmentID       int64          `json:"segment_id"`
	Kind            string         `json:"kind"`
	Reason          string         `json:"reason"`
	ReasonDetail    string         `json:"reason_detail"`
	AcceptedFailure bool           `json:"accepted_failure"`
	Trigger         string         `json:"trigger"`
	Since           time.Time      `json:"since"`
	ClosedAt        time.Time      `json:"closed_at"`
	Failing         []FailureCheck `json:"failing"`
}

func parseReportEvent(row eventRow) (reportEvent, error) {
	ev := reportEvent{ID: row.ID, At: row.At.UTC(), Type: row.Type}
	if strings.TrimSpace(row.Payload) == "" {
		return ev, nil
	}
	var payload reportEventPayload
	if err := json.Unmarshal([]byte(row.Payload), &payload); err != nil {
		return reportEvent{}, fmt.Errorf("decode event %d payload: %w", row.ID, err)
	}
	ev.SegmentID = payload.SegmentID
	ev.Kind = payload.Kind
	ev.Reason = payload.Reason
	ev.ReasonDetail = payload.ReasonDetail
	ev.AcceptedFailure = payload.AcceptedFailure
	ev.Trigger = payload.Trigger
	if !payload.Since.IsZero() {
		ev.Since = payload.Since.UTC()
	}
	if !payload.ClosedAt.IsZero() {
		ev.ClosedAt = payload.ClosedAt.UTC()
	}
	ev.Failing = payload.Failing
	return ev, nil
}

type reportHistogramDef struct {
	name   string
	labels map[string]string
	bounds []float64
}

func reportHistogramDefinitions() []reportHistogramDef {
	defs := make([]reportHistogramDef, 0, 23)
	add := func(name string, labels map[string]string, bounds []float64) {
		defs = append(defs, reportHistogramDef{
			name:   name,
			labels: labels,
			bounds: append([]float64(nil), bounds...),
		})
	}
	for _, result := range []string{"passed", "failed", "other"} {
		add("merge_train_check_run_duration_seconds", map[string]string{"result": result}, reportLongBounds)
	}
	for _, result := range []string{"passed", "failed", "other"} {
		add("merge_train_check_duration_seconds", map[string]string{"result": result}, reportLongBounds)
	}
	for _, kind := range []string{"segment", "urgent"} {
		add("merge_train_check_wait_seconds", map[string]string{"kind": kind}, reportShortBounds)
	}
	add("merge_train_land_wait_seconds", map[string]string{}, reportShortBounds)
	for _, action := range reportFailureActions {
		add("merge_train_failure_wait_seconds", map[string]string{"action": action}, reportShortBounds)
	}
	for _, kind := range []string{"segment", "urgent"} {
		for _, outcome := range []string{"landed", "voided"} {
			add("merge_train_segment_duration_seconds", map[string]string{"kind": kind, "outcome": outcome}, reportLongBounds)
		}
	}
	add("merge_train_breakage_duration_seconds", map[string]string{}, reportBreakageBounds)
	return defs
}

type reportHistogramSeries struct {
	name   string
	labels map[string]string
	bounds []float64
	counts []uint64
	sum    float64
	count  int64
}

type reportHistogramSet struct {
	series []reportHistogramSeries
	index  map[string]int
}

func newReportHistogramSet() *reportHistogramSet {
	defs := reportHistogramDefinitions()
	set := &reportHistogramSet{
		series: make([]reportHistogramSeries, 0, len(defs)),
		index:  make(map[string]int, len(defs)),
	}
	for _, def := range defs {
		entry := reportHistogramSeries{
			name:   def.name,
			labels: cloneReportLabels(def.labels),
			bounds: def.bounds,
			counts: make([]uint64, len(def.bounds)+1),
		}
		set.index[reportHistogramKey(def.name, def.labels)] = len(set.series)
		set.series = append(set.series, entry)
	}
	return set
}

func cloneReportLabels(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func reportHistogramKey(name string, labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var builder strings.Builder
	builder.WriteString(name)
	for _, key := range keys {
		builder.WriteByte(0)
		builder.WriteString(key)
		builder.WriteByte('=')
		builder.WriteString(labels[key])
	}
	return builder.String()
}

func (h *reportHistogramSet) add(name string, labels map[string]string, seconds float64) {
	index, ok := h.index[reportHistogramKey(name, labels)]
	if !ok {
		return
	}
	if math.IsNaN(seconds) || seconds < 0 {
		seconds = 0
	}
	if math.IsInf(seconds, 0) {
		return
	}
	series := &h.series[index]
	for i, bound := range series.bounds {
		if seconds <= bound {
			series.counts[i]++
		}
	}
	series.counts[len(series.bounds)]++
	series.sum += seconds
	series.count++
}

func (h *reportHistogramSet) output() []ReportHistogram {
	out := make([]ReportHistogram, 0, len(h.series))
	for _, series := range h.series {
		out = append(out, ReportHistogram{
			Name:       series.name,
			Labels:     cloneReportLabels(series.labels),
			Bounds:     append([]float64(nil), series.bounds...),
			Counts:     append([]uint64(nil), series.counts...),
			SumSeconds: series.sum,
			Count:      series.count,
			P50Seconds: reportHistogramQuantile(0.5, series.bounds, series.counts),
			P90Seconds: reportHistogramQuantile(0.9, series.bounds, series.counts),
			P99Seconds: reportHistogramQuantile(0.99, series.bounds, series.counts),
		})
	}
	return out
}

func reportHistogramQuantile(q float64, bounds []float64, counts []uint64) float64 {
	if len(bounds) == 0 || len(counts) != len(bounds)+1 {
		return 0
	}
	total := counts[len(bounds)]
	if total == 0 {
		return 0
	}
	rank := q * float64(total)
	index := len(bounds)
	for i := 0; i < len(bounds); i++ {
		if float64(counts[i]) >= rank {
			index = i
			break
		}
	}
	if index == len(bounds) {
		return bounds[len(bounds)-1]
	}
	upper := bounds[index]
	lower := 0.0
	var previous uint64
	if index > 0 {
		lower = bounds[index-1]
		previous = counts[index-1]
	}
	bucketCount := counts[index] - previous
	if bucketCount == 0 {
		return upper
	}
	inBucket := rank - float64(previous)
	if inBucket < 0 {
		inBucket = 0
	}
	return lower + (upper-lower)*(inBucket/float64(bucketCount))
}

func buildReportResponse(target string, targetRow targetRow, from, to time.Time, limit int, data reportData) ReportResponse {
	from = from.UTC()
	to = to.UTC()
	inWindow := func(t time.Time) bool {
		t = t.UTC()
		return !t.Before(from) && !t.After(to)
	}

	segmentByID := make(map[int64]segmentRow, len(data.segments))
	for _, seg := range data.segments {
		segmentByID[seg.ID] = seg
	}
	runsBySegment := make(map[int64][]runRow)
	for _, run := range data.runs {
		runsBySegment[run.SegmentID] = append(runsBySegment[run.SegmentID], run)
	}

	landedSegs := make([]segmentRow, 0, len(data.segments))
	for _, seg := range data.segments {
		if seg.State != "landed" || seg.Ended == nil {
			continue
		}
		ended := seg.Ended.UTC()
		if !inWindow(ended) {
			continue
		}
		seg.Ended = &ended
		landedSegs = append(landedSegs, seg)
	}
	slices.SortStableFunc(landedSegs, func(a, b segmentRow) int {
		if c := compareReportTimes(a.Ended.UTC(), b.Ended.UTC()); c != 0 {
			return -c
		}
		return cmp.Compare(b.ID, a.ID)
	})

	landedAll := make([]ReportLanded, 0, len(landedSegs))
	landedDurations := make([]int64, 0, len(landedSegs))
	for _, seg := range landedSegs {
		landedAt := seg.Ended.UTC()
		duration := floorReportDurationSeconds(landedAt.Sub(seg.AcceptedAt.UTC()))
		landedDurations = append(landedDurations, duration)
		landedAll = append(landedAll, ReportLanded{
			SegmentID:       seg.ID,
			Tag:             seg.Tag,
			Base:            seg.Base,
			Head:            seg.Head,
			LandedAt:        landedAt,
			DurationSeconds: duration,
		})
	}
	landedList := landedAll
	hasMoreLanded := false
	if len(landedList) > limit {
		landedList = landedList[:limit]
		hasMoreLanded = true
	}

	voidedEvents := make([]reportEvent, 0)
	for _, ev := range data.events {
		if ev.Type == "segment_voided" && inWindow(ev.At) {
			voidedEvents = append(voidedEvents, ev)
		}
	}
	slices.SortStableFunc(voidedEvents, func(a, b reportEvent) int {
		if c := compareReportTimes(a.At, b.At); c != 0 {
			return -c
		}
		return cmp.Compare(b.ID, a.ID)
	})
	voidedAll := make([]ReportVoided, 0, len(voidedEvents))
	for _, ev := range voidedEvents {
		tag := ""
		if seg, ok := segmentByID[ev.SegmentID]; ok {
			tag = seg.Tag
		}
		voidedAll = append(voidedAll, ReportVoided{
			SegmentID:    ev.SegmentID,
			Tag:          tag,
			Reason:       ev.Reason,
			ReasonDetail: ev.ReasonDetail,
			VoidedAt:     ev.At.UTC(),
		})
	}
	voidedList := voidedAll
	hasMoreVoided := false
	if len(voidedList) > limit {
		voidedList = voidedList[:limit]
		hasMoreVoided = true
	}

	histograms := newReportHistogramSet()

	checks := ReportChecks{}
	checkRunDurations := make([]float64, 0)
	for _, run := range data.runs {
		if run.Ended == nil {
			continue
		}
		ended := run.Ended.UTC()
		if !inWindow(ended) {
			continue
		}
		if reportServiceCancelledRun(run, data.cancelRunID) {
			continue
		}
		result := reportRunResult(run)
		checks.Runs++
		switch result {
		case "passed":
			checks.Passed++
		case "failed":
			checks.Failed++
		}
		if reportHasTime(run.Started) {
			duration := reportNonNegativeDuration(ended.Sub(run.Started.UTC()))
			seconds := duration.Seconds()
			checkRunDurations = append(checkRunDurations, seconds)
			histograms.add("merge_train_check_run_duration_seconds", map[string]string{"result": result}, seconds)
		}
	}
	checks.MedianRunSeconds = reportFloorSeconds(reportLinearPercentile(checkRunDurations, 0.5))

	type jobAggregate struct {
		name      string
		durations []float64
		runs      int
		passed    int
		failed    int
	}
	jobsByName := make(map[string]*jobAggregate)
	var jobNames []string
	for _, row := range data.checkRuns {
		if row.Completed == nil {
			continue
		}
		completed := row.Completed.UTC()
		if !inWindow(completed) {
			continue
		}
		aggregate := jobsByName[row.Name]
		if aggregate == nil {
			aggregate = &jobAggregate{name: row.Name}
			jobsByName[row.Name] = aggregate
			jobNames = append(jobNames, row.Name)
		}
		result := reportCheckResult(row.Conclusion, row.State)
		aggregate.runs++
		switch result {
		case "passed":
			aggregate.passed++
		case "failed":
			aggregate.failed++
		}
		if reportHasTime(row.Started) {
			duration := reportNonNegativeDuration(completed.Sub(row.Started.UTC()))
			seconds := duration.Seconds()
			aggregate.durations = append(aggregate.durations, seconds)
			histograms.add("merge_train_check_duration_seconds", map[string]string{"result": result}, seconds)
		}
	}
	jobs := make([]ReportJob, 0, len(jobsByName))
	for _, name := range jobNames {
		aggregate := jobsByName[name]
		jobs = append(jobs, ReportJob{
			Name:          aggregate.name,
			Runs:          aggregate.runs,
			Passed:        aggregate.passed,
			Failed:        aggregate.failed,
			MedianSeconds: reportFloorSeconds(reportLinearPercentile(aggregate.durations, 0.5)),
			P90Seconds:    reportFloorSeconds(reportLinearPercentile(aggregate.durations, 0.9)),
		})
	}
	slices.SortStableFunc(jobs, func(a, b ReportJob) int {
		if c := cmp.Compare(a.MedianSeconds, b.MedianSeconds); c != 0 {
			return -c
		}
		return cmp.Compare(a.Name, b.Name)
	})

	firstStarts := make(map[int64]time.Time)
	for _, run := range data.runs {
		if !reportHasTime(run.Started) {
			continue
		}
		started := run.Started.UTC()
		if current, ok := firstStarts[run.SegmentID]; !ok || started.Before(current) {
			firstStarts[run.SegmentID] = started
		}
	}
	firstRunStartedID := make(map[int64]int64)
	segmentVoidedID := make(map[int64]int64)
	for _, ev := range data.events {
		if ev.SegmentID == 0 {
			continue
		}
		switch ev.Type {
		case "run_started":
			if current, ok := firstRunStartedID[ev.SegmentID]; !ok || ev.ID < current {
				firstRunStartedID[ev.SegmentID] = ev.ID
			}
		case "segment_voided":
			if current, ok := segmentVoidedID[ev.SegmentID]; !ok || ev.ID > current {
				segmentVoidedID[ev.SegmentID] = ev.ID
			}
		}
	}
	for _, seg := range data.segments {
		started, ok := firstStarts[seg.ID]
		if !ok || !inWindow(started) {
			continue
		}
		if seg.State == "voided" {
			runStartedID, hasRunStarted := firstRunStartedID[seg.ID]
			voidedID, hasVoided := segmentVoidedID[seg.ID]
			if hasRunStarted && hasVoided && runStartedID > voidedID {
				continue
			}
		}
		duration := reportNonNegativeDuration(started.Sub(seg.AcceptedAt.UTC()))
		histograms.add("merge_train_check_wait_seconds", map[string]string{"kind": reportSegmentKind(seg.Kind)}, duration.Seconds())
	}

	for _, seg := range data.segments {
		if seg.Ended == nil || (seg.State != "landed" && seg.State != "voided") {
			continue
		}
		ended := seg.Ended.UTC()
		if !inWindow(ended) {
			continue
		}
		duration := reportNonNegativeDuration(ended.Sub(seg.AcceptedAt.UTC()))
		histograms.add("merge_train_segment_duration_seconds", map[string]string{
			"kind":    reportSegmentKind(seg.Kind),
			"outcome": seg.State,
		}, duration.Seconds())
	}

	latestPassed := make(map[int64]time.Time)
	latestPassedID := make(map[int64]int64)
	for _, ev := range data.events {
		if ev.Type != "segment_passed" || ev.SegmentID == 0 {
			continue
		}
		at := ev.At.UTC()
		current, ok := latestPassed[ev.SegmentID]
		if !ok || at.After(current) || (at.Equal(current) && ev.ID > latestPassedID[ev.SegmentID]) {
			latestPassed[ev.SegmentID] = at
			latestPassedID[ev.SegmentID] = ev.ID
		}
	}
	for _, seg := range landedSegs {
		passedAt, ok := latestPassed[seg.ID]
		if !ok {
			continue
		}
		duration := reportNonNegativeDuration(seg.Ended.UTC().Sub(passedAt))
		histograms.add("merge_train_land_wait_seconds", map[string]string{}, duration.Seconds())
	}

	pendingFailures := make(map[int64]time.Time)
	for _, ev := range data.events {
		at := ev.At.UTC()
		switch ev.Type {
		case "segment_failed":
			if ev.SegmentID != 0 {
				pendingFailures[ev.SegmentID] = at
			}
		case "segment_retry_requested":
			if start, ok := pendingFailures[ev.SegmentID]; ok {
				reportAddFailureWait(histograms, start, at, "retry", inWindow)
			}
			delete(pendingFailures, ev.SegmentID)
		case "segment_passed":
			if ev.AcceptedFailure {
				if start, ok := pendingFailures[ev.SegmentID]; ok {
					reportAddFailureWait(histograms, start, at, "accept", inWindow)
				}
			}
			delete(pendingFailures, ev.SegmentID)
		case "segment_voided":
			if start, ok := pendingFailures[ev.SegmentID]; ok {
				if action := reportFailureWaitAction(ev.Reason); action != "" {
					reportAddFailureWait(histograms, start, at, action, inWindow)
				}
			}
			delete(pendingFailures, ev.SegmentID)
		}
	}

	breakageRecords := reportBreakageRecords(targetRow, data.events)
	for _, record := range breakageRecords {
		if record.closedAt == nil {
			continue
		}
		closed := record.closedAt.UTC()
		if !inWindow(closed) {
			continue
		}
		duration := reportNonNegativeDuration(closed.Sub(record.since))
		histograms.add("merge_train_breakage_duration_seconds", map[string]string{}, duration.Seconds())
	}
	overlappingBreakages := make([]*reportBreakageEntry, 0, len(breakageRecords))
	for _, record := range breakageRecords {
		if record.since.After(to) {
			continue
		}
		if record.closedAt != nil && record.closedAt.Before(from) {
			continue
		}
		overlappingBreakages = append(overlappingBreakages, record)
	}
	slices.SortStableFunc(overlappingBreakages, func(a, b *reportBreakageEntry) int {
		if c := compareReportTimes(a.since, b.since); c != 0 {
			return -c
		}
		if a.closedAt != nil && b.closedAt != nil {
			if c := compareReportTimes(*a.closedAt, *b.closedAt); c != 0 {
				return -c
			}
		}
		return cmp.Compare(b.seq, a.seq)
	})
	breakageAll := make([]ReportBreakage, 0, len(overlappingBreakages))
	for _, record := range overlappingBreakages {
		item := ReportBreakage{
			Since:   record.since.UTC(),
			Failing: reportNormalizeFailureChecks(record.failing),
		}
		if record.closedAt != nil {
			closed := record.closedAt.UTC()
			item.ClosedAt = &closed
		}
		breakageAll = append(breakageAll, item)
	}
	breakageList := breakageAll
	hasMoreBreakages := false
	if len(breakageList) > limit {
		breakageList = breakageList[:limit]
		hasMoreBreakages = true
	}

	retries := 0
	urgentInserts := 0
	for _, ev := range data.events {
		if !inWindow(ev.At) {
			continue
		}
		switch ev.Type {
		case "segment_retry_requested":
			retries++
		case "segment_accepted":
			kind := ev.Kind
			if kind == "" {
				if seg, ok := segmentByID[ev.SegmentID]; ok {
					kind = seg.Kind
				}
			}
			if kind == "urgent" {
				urgentInserts++
			}
		}
	}

	retriedSegments := make(map[int64]bool)
	acceptedSegments := make(map[int64]bool)
	for _, ev := range data.events {
		switch ev.Type {
		case "segment_retry_requested":
			if ev.SegmentID != 0 {
				retriedSegments[ev.SegmentID] = true
			}
		case "run_started":
			if ev.Trigger == "retry" && ev.SegmentID != 0 {
				retriedSegments[ev.SegmentID] = true
			}
		case "segment_passed":
			if ev.AcceptedFailure && ev.SegmentID != 0 {
				acceptedSegments[ev.SegmentID] = true
			}
		}
	}
	firstPassCount := 0
	for _, seg := range landedSegs {
		if reportSegmentFirstPass(seg, runsBySegment[seg.ID], retriedSegments[seg.ID], acceptedSegments[seg.ID]) {
			firstPassCount++
		}
	}
	rates := ReportRates{
		FirstPassNumerator:      int64(firstPassCount),
		FirstPassDenominator:    int64(len(landedSegs)),
		MedianTimeToLandSeconds: reportMedianIntSeconds(landedDurations),
	}
	if rates.FirstPassDenominator > 0 {
		ratio := float64(rates.FirstPassNumerator) / float64(rates.FirstPassDenominator)
		rates.FirstPass = &ratio
	}

	if landedList == nil {
		landedList = []ReportLanded{}
	}
	if voidedList == nil {
		voidedList = []ReportVoided{}
	}
	if breakageList == nil {
		breakageList = []ReportBreakage{}
	}

	return ReportResponse{
		Target:        target,
		From:          from,
		To:            to,
		Landed:        landedList,
		Voided:        voidedList,
		Checks:        checks,
		Rates:         rates,
		Breakages:     breakageList,
		Retries:       retries,
		UrgentInserts: urgentInserts,
		Performance: ReportPerformance{
			Histograms: histograms.output(),
			Jobs:       jobs,
		},
		HasMore: ReportHasMore{
			Landed:    hasMoreLanded,
			Voided:    hasMoreVoided,
			Breakages: hasMoreBreakages,
		},
	}
}

func reportAddFailureWait(histograms *reportHistogramSet, start, end time.Time, action string, inWindow func(time.Time) bool) {
	if !inWindow(end) {
		return
	}
	duration := reportNonNegativeDuration(end.UTC().Sub(start.UTC()))
	histograms.add("merge_train_failure_wait_seconds", map[string]string{"action": action}, duration.Seconds())
}

func reportFailureWaitAction(reason string) string {
	switch reason {
	case "cancelled":
		return "cancel"
	case "superseded", "timeout", "urgent_insert", "target_changed", "branch_changed", "target_missing":
		return reason
	default:
		return ""
	}
}

func reportServiceCancelledRun(run runRow, cancelRunID map[int64]bool) bool {
	if run.GitHubRunID <= 0 || !cancelRunID[run.GitHubRunID] {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(run.Conclusion), "cancelled")
}

func reportSegmentFirstPass(seg segmentRow, runs []runRow, retried, accepted bool) bool {
	if accepted || seg.AcceptedFailure || seg.AcceptReason != "" || retried {
		return false
	}
	if len(runs) == 0 {
		return false
	}
	for _, run := range runs {
		if run.RunAttempt > 1 {
			return false
		}
	}
	sawPassed := false
	for _, run := range runs {
		switch reportRunResult(run) {
		case "failed":
			return false
		case "passed":
			sawPassed = true
		}
	}
	return sawPassed
}

func reportRunResult(run runRow) string {
	if strings.TrimSpace(run.Verdict) != "" {
		return reportClassifyResult(run.Verdict)
	}
	return reportClassifyResult(run.Conclusion)
}

func reportCheckResult(conclusion, state string) string {
	if strings.TrimSpace(conclusion) != "" {
		return reportClassifyResult(conclusion)
	}
	return reportClassifyResult(state)
}

func reportClassifyResult(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "passed", "pass", "success":
		return "passed"
	case "failed", "fail", "failure", "timed_out", "cancelled", "startup_failure", "action_required", "error":
		return "failed"
	default:
		return "other"
	}
}

func reportSegmentKind(kind string) string {
	if kind == "urgent" {
		return "urgent"
	}
	return "segment"
}

type reportBreakageEntry struct {
	since    time.Time
	failing  []FailureCheck
	closedAt *time.Time
	seq      int64
}

func reportBreakageRecords(row targetRow, events []reportEvent) []*reportBreakageEntry {
	records := make([]*reportBreakageEntry, 0)
	open := make(map[string]*reportBreakageEntry)
	keyOf := func(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
	for _, ev := range events {
		switch ev.Type {
		case "target_breakage_opened":
			since := ev.Since
			if since.IsZero() {
				since = ev.At
			}
			since = since.UTC()
			failing := reportNormalizeFailureChecks(ev.Failing)
			key := keyOf(since)
			if record, ok := open[key]; ok && record.closedAt == nil {
				record.failing = failing
				record.seq = ev.ID
				continue
			}
			record := &reportBreakageEntry{since: since, failing: failing, seq: ev.ID}
			records = append(records, record)
			open[key] = record
		case "target_breakage_closed":
			since := ev.Since
			if since.IsZero() {
				since = ev.At
			}
			since = since.UTC()
			closed := ev.ClosedAt
			if closed.IsZero() {
				closed = ev.At
			}
			closed = closed.UTC()
			key := keyOf(since)
			record, ok := open[key]
			if !ok || record.closedAt != nil {
				record = &reportBreakageEntry{since: since, failing: []FailureCheck{}, seq: ev.ID}
				records = append(records, record)
			}
			closedCopy := closed
			record.closedAt = &closedCopy
			record.seq = ev.ID
			delete(open, key)
		}
	}
	if row.BrokenAt != nil {
		since := row.BrokenAt.UTC()
		failing, parsed := parseReportBreakageDetail(row.BrokenDetail)
		key := keyOf(since)
		record, ok := open[key]
		if !ok || record.closedAt != nil {
			record = nil
			for _, candidate := range records {
				if candidate.closedAt == nil && candidate.since.Equal(since) {
					record = candidate
					break
				}
			}
		}
		if record == nil {
			record = &reportBreakageEntry{since: since, failing: reportNormalizeFailureChecks(failing), seq: row.LastCursor}
			records = append(records, record)
			open[key] = record
		} else if parsed {
			record.failing = reportNormalizeFailureChecks(failing)
		}
	}
	return records
}

func parseReportBreakageDetail(detail string) ([]FailureCheck, bool) {
	trimmed := strings.TrimSpace(detail)
	if trimmed == "" {
		return nil, false
	}
	var checks []FailureCheck
	if err := json.Unmarshal([]byte(trimmed), &checks); err == nil {
		return checks, true
	}
	var wrapper struct {
		Checks []FailureCheck `json:"checks"`
	}
	if err := json.Unmarshal([]byte(trimmed), &wrapper); err == nil && wrapper.Checks != nil {
		return wrapper.Checks, true
	}
	return nil, false
}

func reportNormalizeFailureChecks(checks []FailureCheck) []FailureCheck {
	if len(checks) == 0 {
		return []FailureCheck{}
	}
	out := make([]FailureCheck, len(checks))
	for i, check := range checks {
		if check.Tests == nil {
			check.Tests = []string{}
		} else {
			check.Tests = append([]string(nil), check.Tests...)
		}
		out[i] = check
	}
	return out
}

func compareReportTimes(a, b time.Time) int {
	if a.Before(b) {
		return -1
	}
	if a.After(b) {
		return 1
	}
	return 0
}

func reportHasTime(t *time.Time) bool {
	return t != nil && !t.IsZero()
}

func reportNonNegativeDuration(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	return d
}

func floorReportDurationSeconds(d time.Duration) int64 {
	seconds := int64(d / time.Second)
	if d%time.Second < 0 {
		seconds--
	}
	return seconds
}

func reportFloorSeconds(seconds float64) int64 {
	if math.IsNaN(seconds) || seconds <= 0 {
		return 0
	}
	return int64(math.Floor(seconds))
}

func reportLinearPercentile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	if len(sorted) == 1 {
		return sorted[0]
	}
	if q < 0 {
		q = 0
	}
	if q > 1 {
		q = 1
	}
	position := q * float64(len(sorted)-1)
	lower := int(math.Floor(position))
	upper := int(math.Ceil(position))
	if lower == upper {
		return sorted[lower]
	}
	fraction := position - float64(lower)
	return sorted[lower] + (sorted[upper]-sorted[lower])*fraction
}

func reportMedianIntSeconds(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	sum := sorted[middle-1] + sorted[middle]
	if sum < 0 && sum%2 != 0 {
		return sum/2 - 1
	}
	return sum / 2
}
