package train

import (
	"bytes"
	"encoding/json"
	"time"
)

// StatusRequest is the request of train.status.
type StatusRequest struct {
	// Target is the target branch name; a slash is written as ~ in the path.
	Target string `path:"target" description:"Target branch name; a slash is written as ~ in the path."`
}

// StatusResponse is the target snapshot returned by train.status.
type StatusResponse struct {
	// Target is the target branch name.
	Target string `json:"target" required:"true" description:"Target branch name."`
	// TargetHead is the remote target head known to the service.
	TargetHead string `json:"target_head" required:"true" description:"Remote target head known to the service."`
	// NextBase is the base for the next segment: the last open segment head, or target_head when the queue is empty.
	NextBase string `json:"next_base" required:"true" description:"Base for the next segment: the last open segment head, or target_head when the queue is empty."`
	// Segments are the open merge segments in acceptance order.
	Segments []SegmentStatus `json:"segments" required:"true" description:"Open merge segments in acceptance order."`
	// Resources are the available capacity per pool.
	Resources map[string]ResourceStatus `json:"resources" required:"true" description:"Available capacity per pool."`
	// Broken is the breakage state, or null when the target is healthy.
	Broken *BreakageStatus `json:"broken" required:"true" nullable:"true" description:"Breakage state, or null when the target is healthy."`
	// Paused is false when the target is not paused, otherwise an object with since and reason.
	Paused PausedStatus `json:"paused" required:"true" description:"False when the target is not paused, otherwise an object with since and reason."`
	// ObservedAt is the time the target head in the snapshot was last recorded from GitHub, updated by the periodic tick, sync or landing; submit validation also reads GitHub but does not update it. It is not the time of this query; it may be earlier than this call and earlier than accepted_at of a segment in the same response.
	ObservedAt time.Time `json:"observed_at" required:"true" description:"Time the target head in the snapshot was last recorded from GitHub, updated by the periodic tick, sync or landing; submit validation also reads GitHub but does not update it. It is not the time of this query; it may be earlier than this call and earlier than accepted_at of a segment in the same response."`
	// Cursor is the latest event cursor of the target.
	Cursor int64 `json:"cursor" required:"true" description:"Latest event cursor of the target."`
}

// SegmentStatus is one open merge segment in a target snapshot.
type SegmentStatus struct {
	// SegmentID is the segment identifier, also its acceptance order.
	SegmentID int64 `json:"segment_id" required:"true" description:"Segment identifier, also its acceptance order."`
	// Kind is the segment kind.
	Kind string `json:"kind" required:"true" enum:"segment,urgent" description:"Segment kind."`
	// Branch is the remote segment branch name.
	Branch string `json:"branch" required:"true" description:"Remote segment branch name."`
	// Base is the segment base commit.
	Base string `json:"base" required:"true" description:"Segment base commit."`
	// Head is the segment head commit.
	Head string `json:"head" required:"true" description:"Segment head commit."`
	// State is the segment state.
	State string `json:"state" required:"true" enum:"accepted,checking,passed,failed" description:"Segment state."`
	// CheckPR is the check request pull request number, or null before one exists.
	CheckPR *int `json:"check_pr" required:"true" nullable:"true" description:"Check request pull request number, or null before one exists."`
	// Tag is the opaque caller tag.
	Tag string `json:"tag" required:"true" description:"Opaque caller tag."`
	// RequestedBy is the caller that submitted the segment.
	RequestedBy string `json:"requested_by" required:"true" description:"Caller that submitted the segment."`
	// AcceptedAt is when the segment was accepted, in UTC.
	AcceptedAt time.Time `json:"accepted_at" required:"true" description:"When the segment was accepted, in UTC."`
	// BlockedBy is the first applicable reason the segment is not advancing.
	BlockedBy string `json:"blocked_by" required:"true" enum:"failure_pending,branch_protected,breakage,paused,resources,predecessor_not_landed,waiting_for_check,none" description:"First applicable reason the segment is not advancing."`
	// BlockedDetail is the detail for blocked_by, or null.
	BlockedDetail *string `json:"blocked_detail" required:"true" nullable:"true" description:"Detail for blocked_by, or null."`
	// Failure is the failure evidence when state is failed, otherwise null.
	Failure *FailureEvidence `json:"failure" required:"true" nullable:"true" description:"Failure evidence when state is failed, otherwise null."`
}

// FailureCheck is one failed required check in failure evidence.
type FailureCheck struct {
	// Check is the check name.
	Check string `json:"check" required:"true" description:"Check name."`
	// AppID is the GitHub App identifier; zero when not bound.
	AppID int64 `json:"app_id" required:"true" description:"GitHub App identifier; zero when not bound."`
	// Source is the check run or commit status source of the failure.
	Source string `json:"source" required:"true" enum:"check_run,commit_status" description:"Source of the failure."`
	// RunID is the GitHub workflow run identifier, or null.
	RunID *int64 `json:"run_id" required:"true" nullable:"true" description:"GitHub workflow run identifier, or null."`
	// Job is the failed job name, or null.
	Job *string `json:"job" required:"true" nullable:"true" description:"Failed job name, or null."`
	// Tests are the failed test names extracted from the job log.
	Tests []string `json:"tests" required:"true" description:"Failed test names extracted from the job log."`
	// Conclusion is the check conclusion, or null for a commit status.
	Conclusion *string `json:"conclusion" required:"true" nullable:"true" description:"Check conclusion, or null for a commit status."`
	// State is the commit status state, or null for a check run.
	State *string `json:"state" required:"true" nullable:"true" description:"Commit status state, or null for a check run."`
	// LogURL is the link to the job log, or null.
	LogURL *string `json:"log_url" required:"true" nullable:"true" description:"Link to the job log, or null."`
	// TargetURL is the link to the commit status target, or null.
	TargetURL *string `json:"target_url" required:"true" nullable:"true" description:"Link to the commit status target, or null."`
}

// FailureEvidence describes why a segment failed.
type FailureEvidence struct {
	// Checks are the failed required checks.
	Checks []FailureCheck `json:"checks" required:"true" description:"Failed required checks."`
	// DiffFiles are the changed files relative to base, capped for events.
	DiffFiles []string `json:"diff_files" required:"true" description:"Changed files relative to base, capped for events."`
	// DiffFileCount is the total changed files before capping.
	DiffFileCount int `json:"diff_file_count" required:"true" description:"Total changed files before capping."`
	// Attempts is the number of check attempts observed.
	Attempts int `json:"attempts" required:"true" description:"Number of check attempts observed."`
}

// SegmentFailure names the same failure evidence shape as FailureEvidence.
type SegmentFailure = FailureEvidence

// BreakageStatus describes a broken target head.
type BreakageStatus struct {
	// Since is when the breakage opened.
	Since time.Time `json:"since" required:"true" description:"When the breakage opened."`
	// Failing lists the failed required checks on the target head.
	Failing []FailureCheck `json:"failing" required:"true" description:"Failed required checks on the target head."`
	// LastPassed is the last target head whose required checks passed.
	LastPassed string `json:"last_passed" required:"true" description:"Last target head whose required checks passed."`
}

// PausedStatus marshals as false when not paused and as an object otherwise.
type PausedStatus struct {
	// Paused reports whether the target is paused.
	Paused bool `json:"-"`
	// Since is when the target was paused.
	Since time.Time `json:"since" required:"true" description:"When the target was paused."`
	// Reason is the pause reason.
	Reason string `json:"reason" required:"true" description:"Reason the target was paused."`
}

// MarshalJSON writes false when the target is not paused, otherwise the pause object.
func (p PausedStatus) MarshalJSON() ([]byte, error) {
	if !p.Paused {
		return []byte("false"), nil
	}
	return json.Marshal(struct {
		Since  time.Time `json:"since"`
		Reason string    `json:"reason"`
	}{Since: p.Since.UTC(), Reason: p.Reason})
}

// UnmarshalJSON accepts false or a pause object.
func (p *PausedStatus) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("false")) {
		*p = PausedStatus{}
		return nil
	}
	var value struct {
		Since  time.Time `json:"since"`
		Reason string    `json:"reason"`
	}
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return err
	}
	*p = PausedStatus{Paused: true, Since: value.Since, Reason: value.Reason}
	return nil
}

// JSONSchemaBytes publishes the union of false and the pause object.
func (PausedStatus) JSONSchemaBytes() ([]byte, error) {
	return []byte(`{"oneOf":[{"type":"boolean","const":false},{"type":"object","properties":{"since":{"type":"string","format":"date-time","description":"When the target was paused."},"reason":{"type":"string","description":"Reason the target was paused."}},"required":["since","reason"],"additionalProperties":false}]}`), nil
}

// ResourceStatus reports capacity for one pool. Hosted pools set MaxConcurrentJobs
// and InProgress; self-hosted pools set Online and Busy.
type ResourceStatus struct {
	// Online is the number of online self-hosted runners for this label.
	Online *int `json:"online,omitempty" description:"Online self-hosted runners for this label."`
	// Busy is the number of busy self-hosted runners for this label.
	Busy *int `json:"busy,omitempty" description:"Busy self-hosted runners for this label."`
	// MaxConcurrentJobs is the configured hosted concurrency limit, or null when unlimited.
	MaxConcurrentJobs *int `json:"max_concurrent_jobs" nullable:"true" description:"Configured hosted concurrency limit, or null when unlimited."`
	// InProgress is the number of hosted jobs currently queued or running.
	InProgress *int `json:"in_progress,omitempty" description:"Hosted jobs currently queued or running."`
	// Pending is the number of reservations granted by this service but not yet visible in the GitHub snapshot.
	Pending int `json:"pending" required:"true" description:"Reservations granted by this service but not yet visible in the GitHub snapshot."`
	// Available is the available capacity after pending reservations, or null when hosted concurrency is unlimited.
	Available *int `json:"available" required:"true" nullable:"true" description:"Available capacity after pending reservations, or null when hosted concurrency is unlimited."`
}

// MarshalJSON writes the hosted pool fields or the self-hosted runner fields.
func (r ResourceStatus) MarshalJSON() ([]byte, error) {
	fields := make(map[string]any, 6)
	if r.Online == nil && r.Busy == nil {
		fields["max_concurrent_jobs"] = r.MaxConcurrentJobs
		if r.InProgress != nil {
			fields["in_progress"] = *r.InProgress
		}
	} else {
		if r.Online != nil {
			fields["online"] = *r.Online
		}
		if r.Busy != nil {
			fields["busy"] = *r.Busy
		}
	}
	fields["pending"] = r.Pending
	fields["available"] = r.Available
	return json.Marshal(fields)
}

// SubmitRequest is the request of train.submit.
type SubmitRequest struct {
	// Target is the target branch name matching allowed-targets.
	Target string `json:"target" required:"true" description:"Target branch name matching allowed-targets."`
	// Branch is the remote merge segment branch, starting with train/<target>/.
	Branch string `json:"branch" required:"true" description:"Remote merge segment branch, starting with train/<target>/."`
	// Head is the merge segment head commit SHA.
	Head string `json:"head" required:"true" description:"Merge segment head commit SHA."`
	// Base is the next base in normal mode, or an insert point in urgent mode.
	Base string `json:"base" required:"true" description:"Next base in normal mode, or an insert point in urgent mode."`
	// Tag is the opaque caller association tag.
	Tag string `json:"tag,omitempty" description:"Opaque caller association tag."`
	// RequestedBy is the identifier of the caller.
	RequestedBy string `json:"requested_by" required:"true" description:"Identifier of the caller."`
	// Mode is the submission mode; normal is the default.
	Mode string `json:"mode,omitempty" enum:"normal,urgent" description:"Submission mode; normal is the default."`
	// Reason is the urgent submission reason, at most 1024 bytes; normal mode ignores it.
	Reason string `json:"reason,omitempty" description:"Required for urgent submissions, at most 1024 bytes."`
}

// SubmitResponse is the answer of train.submit.
type SubmitResponse struct {
	// SegmentID is the accepted segment identifier, or the existing segment on an idempotent match.
	SegmentID int64 `json:"segment_id" required:"true" description:"Accepted segment identifier, or the existing segment on an idempotent match."`
	// State is the current state of the returned segment.
	State string `json:"state" required:"true" enum:"accepted,checking,passed,failed" description:"Current state of the returned segment."`
	// Position is the 1-based position among open segments.
	Position int `json:"position" required:"true" description:"Position among open segments, starting at 1."`
	// AcceptedAt is when the segment was accepted, in UTC.
	AcceptedAt time.Time `json:"accepted_at" required:"true" description:"When the segment was accepted, in UTC."`
	// VoidedSegments are the segments voided by an urgent insert; empty for a normal submission.
	VoidedSegments []int64 `json:"voided_segments" required:"true" description:"Segments voided by an urgent insert; empty for a normal submission."`
	// Cursor is the latest event cursor of the target.
	Cursor int64 `json:"cursor" required:"true" description:"Latest event cursor of the target."`
}

// CancelRequest is the request of train.cancel.
type CancelRequest struct {
	// ID is the segment identifier.
	ID int64 `path:"id" description:"Segment identifier."`
	// Reason is the cancellation reason, at most 1024 bytes.
	Reason string `json:"reason" required:"true" description:"Reason for cancelling, at most 1024 bytes."`
	// RequestedBy is the identifier of the caller.
	RequestedBy string `json:"requested_by" required:"true" description:"Identifier of the caller."`
}

// CancelResponse is the answer of train.cancel.
type CancelResponse struct {
	// VoidedSegments are the voided segments in acceptance order.
	VoidedSegments []int64 `json:"voided_segments" required:"true" description:"Voided segments in acceptance order."`
	// NextBase is the next base after rolling back.
	NextBase string `json:"next_base" required:"true" description:"Next base after rolling back."`
	// Cursor is the latest event cursor of the target.
	Cursor int64 `json:"cursor" required:"true" description:"Latest event cursor of the target."`
}

// RetryRequest is the request of train.retry.
type RetryRequest struct {
	// ID is the segment identifier.
	ID int64 `path:"id" description:"Segment identifier."`
	// RequestedBy is the identifier of the caller.
	RequestedBy string `json:"requested_by" required:"true" description:"Identifier of the caller."`
}

// RetryResponse is the answer of train.retry.
type RetryResponse struct {
	// State is the segment state after accepting the retry.
	State string `json:"state" required:"true" enum:"checking" description:"Segment state after accepting the retry."`
	// Cursor is the latest event cursor of the target.
	Cursor int64 `json:"cursor" required:"true" description:"Latest event cursor of the target."`
}

// AcceptRequest is the request of train.accept.
type AcceptRequest struct {
	// ID is the segment identifier.
	ID int64 `path:"id" description:"Segment identifier."`
	// Reason is the failure acceptance reason, at most 1024 bytes.
	Reason string `json:"reason" required:"true" description:"Reason for accepting the failure, at most 1024 bytes."`
	// RequestedBy is the identifier of the caller.
	RequestedBy string `json:"requested_by" required:"true" description:"Identifier of the caller."`
}

// AcceptResponse is the answer of train.accept.
type AcceptResponse struct {
	// State is the segment state after accepting the failure.
	State string `json:"state" required:"true" enum:"passed" description:"Segment state after accepting the failure."`
	// Cursor is the latest event cursor of the target.
	Cursor int64 `json:"cursor" required:"true" description:"Latest event cursor of the target."`
}

// EventsRequest is the request of train.events.
type EventsRequest struct {
	// Target is the target branch name; a slash is written as ~ in the path.
	Target string `path:"target" description:"Target branch name; a slash is written as ~ in the path."`
	// Since is the exclusive start cursor; omitted starts at the current latest cursor.
	Since string `query:"since" description:"Exclusive start cursor; omitted starts at the current latest cursor."`
	// Wait is the long-poll wait in seconds, 0 to 30; omitted is 0.
	Wait string `query:"wait" description:"Long-poll wait in seconds, 0 to 30; omitted is 0."`
	// Limit is the maximum number of events in the page, 1 to 1000; omitted is 200.
	Limit string `query:"limit" description:"Maximum events in the page, 1 to 1000; omitted is 200."`
	// Until is the inclusive upper cursor bound; omitted reads up to the current latest cursor.
	Until string `query:"until" description:"Inclusive upper cursor bound; omitted reads up to the current latest cursor."`
}

// EventsResponse is the answer of train.events.
type EventsResponse struct {
	// Events are the events after the requested cursor in ascending id order.
	Events []Event `json:"events" required:"true" description:"Events after the requested cursor in ascending id order."`
	// NextCursor is the cursor of the last returned event, or the requested since when empty.
	NextCursor int64 `json:"next_cursor" required:"true" description:"Cursor of the last returned event, or the requested since when empty."`
	// HasMore reports whether more matching events remain after next_cursor.
	HasMore bool `json:"has_more" required:"true" description:"Whether more matching events remain after next_cursor."`
}

// WatchRequest is the request of train.watch.
type WatchRequest struct {
	// Target is the target branch name; a slash is written as ~ in the path.
	Target string `path:"target" description:"Target branch name; a slash is written as ~ in the path."`
}

// ReportRequest is the request of train.report.
type ReportRequest struct {
	// Target is the target branch name; a slash is written as ~ in the path.
	Target string `path:"target" description:"Target branch name; a slash is written as ~ in the path."`
	// Since is the window start as an RFC3339 time; omitted defaults to 30 days before now.
	Since string `query:"since" description:"Window start as an RFC3339 time; omitted defaults to 30 days before now."`
	// Limit is the maximum number of entries per list, 1 to 1000; omitted is 200.
	Limit string `query:"limit" description:"Maximum entries per list, 1 to 1000; omitted is 200."`
}

// ReportResponse is the report returned by train.report.
type ReportResponse struct {
	// Target is the target branch name.
	Target string `json:"target" required:"true" description:"Target branch name."`
	// From is the window start in UTC.
	From time.Time `json:"from" required:"true" description:"Window start in UTC."`
	// To is the window end in UTC.
	To time.Time `json:"to" required:"true" description:"Window end in UTC."`
	// Landed lists the segments landed in the window.
	Landed []ReportLanded `json:"landed" required:"true" description:"Recently landed segments in the window."`
	// Voided lists the segments voided in the window.
	Voided []ReportVoided `json:"voided" required:"true" description:"Recently voided segments in the window."`
	// Checks holds the check run statistics.
	Checks ReportChecks `json:"checks" required:"true" description:"Check run statistics."`
	// Rates holds the first-pass and landing duration rates.
	Rates ReportRates `json:"rates" required:"true" description:"First-pass and landing duration rates."`
	// Breakages lists the breakages overlapping the window.
	Breakages []ReportBreakage `json:"breakages" required:"true" description:"Breakages overlapping the window."`
	// Retries is the number of retry operations accepted in the window.
	Retries int `json:"retries" required:"true" description:"Retry operations accepted in the window."`
	// UrgentInserts is the number of urgent segments accepted in the window.
	UrgentInserts int `json:"urgent_inserts" required:"true" description:"Urgent segments accepted in the window."`
	// Performance holds the histograms and per-check job timing.
	Performance ReportPerformance `json:"performance" required:"true" description:"Histograms and per-check job timing."`
	// HasMore reports which lists were truncated by limit.
	HasMore ReportHasMore `json:"has_more" required:"true" description:"Which lists were truncated by limit."`
}

// ReportLanded is one landed segment in a report.
type ReportLanded struct {
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" required:"true" description:"Segment identifier."`
	// Tag is the opaque caller tag supplied at submission; empty when no tag was supplied.
	Tag string `json:"tag" required:"true" description:"Opaque caller tag supplied at submission; empty when no tag was supplied."`
	// Base is the landed base commit.
	Base string `json:"base" required:"true" description:"Landed base commit."`
	// Head is the landed head commit.
	Head string `json:"head" required:"true" description:"Landed head commit."`
	// LandedAt is when the segment landed.
	LandedAt time.Time `json:"landed_at" required:"true" description:"When the segment landed."`
	// DurationSeconds is the landed time minus accepted time in whole seconds.
	DurationSeconds int64 `json:"duration_seconds" required:"true" description:"Landed time minus accepted time in whole seconds."`
}

// ReportVoided is one voided segment in a report.
type ReportVoided struct {
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" required:"true" description:"Segment identifier."`
	// Tag is the opaque caller tag supplied at submission; empty when no tag was supplied or when the segment record is no longer available.
	Tag string `json:"tag" required:"true" description:"Opaque caller tag supplied at submission; empty when no tag was supplied or when the segment record is no longer available."`
	// Reason is the void reason.
	Reason string `json:"reason" required:"true" enum:"cancelled,superseded,timeout,target_changed,urgent_insert,branch_changed,target_missing" description:"Void reason."`
	// ReasonDetail is the free-form detail supplied by the caller.
	ReasonDetail string `json:"reason_detail" required:"true" description:"Free-form detail supplied by the caller."`
	// VoidedAt is when the segment was voided.
	VoidedAt time.Time `json:"voided_at" required:"true" description:"When the segment was voided."`
}

// ReportBreakage is one breakage period in a report.
type ReportBreakage struct {
	// Since is when the breakage opened.
	Since time.Time `json:"since" required:"true" description:"When the breakage opened."`
	// Failing lists the failed target checks.
	Failing []FailureCheck `json:"failing" required:"true" description:"Failed target checks."`
	// ClosedAt is when the breakage closed, omitted while open.
	ClosedAt *time.Time `json:"closed_at,omitempty" description:"When the breakage closed, omitted while open."`
}

// ReportChecks aggregates check runs in the report window.
type ReportChecks struct {
	// Runs is the number of completed check runs in the window.
	Runs int `json:"runs" required:"true" description:"Completed check runs in the window."`
	// Passed is the number of runs whose first verdict passed.
	Passed int `json:"passed" required:"true" description:"Runs whose first verdict passed."`
	// Failed is the number of runs whose first verdict failed.
	Failed int `json:"failed" required:"true" description:"Runs whose first verdict failed."`
	// MedianRunSeconds is the median run duration in whole seconds.
	MedianRunSeconds int64 `json:"median_run_seconds" required:"true" description:"Median run duration in whole seconds."`
}

// ReportRates reports first-pass and landing duration rates.
type ReportRates struct {
	// FirstPass is the first-pass ratio; omitted when no segment landed.
	FirstPass *float64 `json:"first_pass,omitempty" description:"First-pass ratio; omitted when no segment landed."`
	// FirstPassNumerator is the number of segments that passed on the first run without retry or accept.
	FirstPassNumerator int64 `json:"first_pass_numerator" required:"true" description:"Segments that passed on the first run without retry or accept."`
	// FirstPassDenominator is the number of landed segments in the window.
	FirstPassDenominator int64 `json:"first_pass_denominator" required:"true" description:"Landed segments in the window."`
	// MedianTimeToLandSeconds is the median landing duration in whole seconds.
	MedianTimeToLandSeconds int64 `json:"median_time_to_land_seconds" required:"true" description:"Median landing duration in whole seconds."`
}

// ReportPerformance reports window histograms and per-check job timings.
type ReportPerformance struct {
	// Histograms are the fixed report histograms over the window.
	Histograms []ReportHistogram `json:"histograms" required:"true" description:"Fixed report histograms over the window."`
	// Jobs holds check timing grouped by required check name.
	Jobs []ReportJob `json:"jobs" required:"true" description:"Check timing grouped by required check name."`
}

// ReportHistogram is one cumulative histogram in report performance.
type ReportHistogram struct {
	// Name is the metric name.
	Name string `json:"name" required:"true" description:"Metric name."`
	// Labels are the metric labels without target.
	Labels map[string]string `json:"labels" required:"true" description:"Metric labels without target."`
	// Bounds are the upper bounds in seconds.
	Bounds []float64 `json:"bounds" required:"true" description:"Upper bounds in seconds."`
	// Counts are the cumulative counts; one more entry than bounds, ending at +Inf.
	Counts []uint64 `json:"counts" required:"true" description:"Cumulative counts; one more entry than bounds, ending at +Inf."`
	// SumSeconds is the sum of observed durations in seconds.
	SumSeconds float64 `json:"sum_seconds" required:"true" description:"Sum of observed durations in seconds."`
	// Count is the total number of observations.
	Count int64 `json:"count" required:"true" description:"Total observations."`
	// P50Seconds is the estimated 50th percentile in seconds.
	P50Seconds float64 `json:"p50_seconds" required:"true" description:"Estimated 50th percentile in seconds."`
	// P90Seconds is the estimated 90th percentile in seconds.
	P90Seconds float64 `json:"p90_seconds" required:"true" description:"Estimated 90th percentile in seconds."`
	// P99Seconds is the estimated 99th percentile in seconds.
	P99Seconds float64 `json:"p99_seconds" required:"true" description:"Estimated 99th percentile in seconds."`
}

// ReportJob aggregates timings for one required check name.
type ReportJob struct {
	// Name is the required check name.
	Name string `json:"name" required:"true" description:"Required check name."`
	// Runs is the number of completed runs in the window.
	Runs int `json:"runs" required:"true" description:"Completed runs in the window."`
	// Passed is the number of passed runs.
	Passed int `json:"passed" required:"true" description:"Passed runs."`
	// Failed is the number of failed runs.
	Failed int `json:"failed" required:"true" description:"Failed runs."`
	// MedianSeconds is the median duration in whole seconds.
	MedianSeconds int64 `json:"median_seconds" required:"true" description:"Median duration in whole seconds."`
	// P90Seconds is the 90th percentile duration in whole seconds.
	P90Seconds int64 `json:"p90_seconds" required:"true" description:"90th percentile duration in whole seconds."`
}

// ReportHasMore marks truncated report lists.
type ReportHasMore struct {
	// Landed reports whether landed was truncated.
	Landed bool `json:"landed" required:"true" description:"Whether landed was truncated."`
	// Voided reports whether voided was truncated.
	Voided bool `json:"voided" required:"true" description:"Whether voided was truncated."`
	// Breakages reports whether breakages was truncated.
	Breakages bool `json:"breakages" required:"true" description:"Whether breakages was truncated."`
}

// SyncRequest is the request of train.sync.
type SyncRequest struct {
	// Target is the target branch name; a slash is written as ~ in the path.
	Target string `path:"target" description:"Target branch name; a slash is written as ~ in the path."`
}

// SyncResponse is the answer of train.sync.
type SyncResponse struct {
	// Cursor is the latest event cursor after the tick.
	Cursor int64 `json:"cursor" required:"true" description:"Latest event cursor after the tick."`
	// ObservedAt is the time of the target head observation after the tick.
	ObservedAt time.Time `json:"observed_at" required:"true" description:"Time of the target head observation after the tick."`
}

// PauseRequest is the request of train.pause.
type PauseRequest struct {
	// Target is the target branch name; a slash is written as ~ in the path.
	Target string `path:"target" description:"Target branch name; a slash is written as ~ in the path."`
	// Reason is the pause reason, at most 1024 bytes.
	Reason string `json:"reason" required:"true" description:"Reason for pausing, at most 1024 bytes."`
	// RequestedBy is the identifier of the caller.
	RequestedBy string `json:"requested_by" required:"true" description:"Identifier of the caller."`
}

// PauseResponse is the answer of train.pause.
type PauseResponse struct {
	// State is the paused state.
	State string `json:"state" required:"true" enum:"paused" description:"Paused state."`
	// Since is when the pause started.
	Since time.Time `json:"since" required:"true" description:"When the pause started."`
	// Reason is the pause reason.
	Reason string `json:"reason" required:"true" description:"Reason of the pause."`
	// LandingSegmentID is the segment whose landing result is unknown, omitted when none.
	LandingSegmentID int64 `json:"landing_segment_id,omitempty" description:"Segment whose landing result is unknown, omitted when none."`
}

// ResumeRequest is the request of train.resume.
type ResumeRequest struct {
	// Target is the target branch name; a slash is written as ~ in the path.
	Target string `path:"target" description:"Target branch name; a slash is written as ~ in the path."`
	// Reason is the optional reason for resuming, at most 1024 bytes.
	Reason string `json:"reason,omitempty" description:"Optional reason for resuming, at most 1024 bytes."`
	// RequestedBy is the identifier of the caller.
	RequestedBy string `json:"requested_by" required:"true" description:"Identifier of the caller."`
}

// ResumeResponse is the answer of train.resume.
type ResumeResponse struct {
	// State is the target state after resuming.
	State string `json:"state" required:"true" enum:"running,broken" description:"Target state after resuming."`
}

// ConfigResponse is the effective configuration returned by train.config.
type ConfigResponse struct {
	// DefaultTarget is the configured default target.
	DefaultTarget string `json:"default_target" required:"true" description:"Configured default target."`
	// AllowedTargets are the configured allowed target patterns.
	AllowedTargets []string `json:"allowed_targets" required:"true" description:"Configured allowed target patterns."`
	// MaxTargets is the maximum number of registered targets.
	MaxTargets int `json:"max_targets" required:"true" description:"Maximum registered targets."`
	// Targets lists each target with its provenance in display order.
	Targets []TargetConfig `json:"targets" required:"true" description:"Target provenance in display order."`
	// TrainCapacity is the maximum number of open segments per target.
	TrainCapacity int `json:"train_capacity" required:"true" description:"Maximum open segments per target."`
	// PollInterval is the GitHub poll interval.
	PollInterval string `json:"poll_interval" required:"true" description:"GitHub poll interval."`
	// FailureTimeout is the wait before voiding an untouched failed segment.
	FailureTimeout string `json:"failure_timeout" required:"true" description:"Wait before voiding an untouched failed segment."`
	// MaxConcurrentJobs is the hosted concurrency limit, or null when unlimited.
	MaxConcurrentJobs *int `json:"max_concurrent_jobs" required:"true" nullable:"true" description:"Hosted concurrency limit, or null when unlimited."`
	// SelfHostedLabels are the configured self-hosted runner labels.
	SelfHostedLabels []string `json:"self_hosted_labels" required:"true" description:"Configured self-hosted runner labels."`
	// HistoryRetention is the retention for ended history.
	HistoryRetention string `json:"history_retention" required:"true" description:"Retention for ended history."`
	// EventRetention is the retention for events.
	EventRetention string `json:"event_retention" required:"true" description:"Retention for events."`
	// CleanupInterval is the retention cleanup interval.
	CleanupInterval string `json:"cleanup_interval" required:"true" description:"Retention cleanup interval."`
}

// TargetConfig records how a target became known to the service.
type TargetConfig struct {
	// Name is the target branch name.
	Name string `json:"name" required:"true" description:"Target branch name."`
	// Source is "configured" for a literal allowed pattern and "implicit" for an auto-registered target.
	Source string `json:"source" required:"true" enum:"configured,implicit" description:"configured for a literal allowed pattern, implicit for an auto-registered target."`
}

// ErrorBody is the shared base problem document shape of error responses.
type ErrorBody struct {
	// Type is the machine-readable problem code, urn:merge-train:<code>.
	Type string `json:"type" required:"true" description:"Machine-readable problem code, urn:merge-train:<code>."`
	// Title is the short summary of the problem.
	Title string `json:"title" description:"Short summary of the problem."`
	// Status is the HTTP status code repeated in the document.
	Status int `json:"status" required:"true" description:"HTTP status code repeated in the document."`
	// Detail is the explanation of this occurrence.
	Detail string `json:"detail" description:"Explanation of this occurrence."`
	// Instance is the URI identifying this occurrence when available.
	Instance string `json:"instance" description:"URI identifying this occurrence when available."`
}

// InvalidRequestErrorBody is the 400 problem carrying target mismatch extensions.
type InvalidRequestErrorBody struct {
	ErrorBody
	// Target is the rejected target name.
	Target string `json:"target,omitempty" description:"Rejected target name."`
	// AllowedTargets are the patterns the target must match.
	AllowedTargets []string `json:"allowed_targets,omitempty" description:"Patterns the target must match."`
}

// EventsInvalidRequestErrorBody is the 400 problem of train.events.
type EventsInvalidRequestErrorBody struct {
	ErrorBody
	// Target is the rejected target name.
	Target string `json:"target,omitempty" description:"Rejected target name."`
	// AllowedTargets are the patterns the target must match.
	AllowedTargets []string `json:"allowed_targets,omitempty" description:"Patterns the target must match."`
	// LatestCursor is the current latest cursor of the target.
	LatestCursor int64 `json:"latest_cursor,omitempty" description:"Current latest cursor of the target."`
}

// ConflictErrorBody is the 409 problem carrying conflict extensions.
type ConflictErrorBody struct {
	ErrorBody
	// NextBase is the current next base or insert point.
	NextBase string `json:"next_base,omitempty" description:"Current next base or insert point."`
	// CurrentTargetHead is the current remote target head.
	CurrentTargetHead string `json:"current_target_head,omitempty" description:"Current remote target head."`
	// InsertPoints are the valid urgent insert points: target head and open segment heads.
	InsertPoints []string `json:"insert_points,omitempty" description:"Valid urgent insert points: target head and open segment heads."`
	// ActualHead is the actual remote head of the submitted branch.
	ActualHead string `json:"actual_head,omitempty" description:"Actual remote head of the submitted branch."`
	// BranchInFlight is the identifier of the open segment using the branch.
	BranchInFlight int64 `json:"branch_in_flight,omitempty" description:"Identifier of the open segment using the branch."`
	// Capacity is the configured train capacity.
	Capacity int `json:"capacity,omitempty" description:"Configured train capacity."`
	// MaxTargets is the configured maximum number of registered targets.
	MaxTargets int `json:"max_targets,omitempty" description:"Configured maximum registered targets."`
	// LandingSegmentID is the segment whose landing result is unknown.
	LandingSegmentID int64 `json:"landing_segment_id,omitempty" description:"Segment whose landing result is unknown."`
}

// CursorExpiredErrorBody is the 410 problem of train.events.
type CursorExpiredErrorBody struct {
	ErrorBody
	// OldestSupportedCursor is the smallest cursor that will not expire.
	OldestSupportedCursor int64 `json:"oldest_supported_cursor,omitempty" description:"Smallest cursor that will not expire."`
	// LatestCursor is the current latest cursor of the target.
	LatestCursor int64 `json:"latest_cursor,omitempty" description:"Current latest cursor of the target."`
}

// FixedBy identifies the segment that fixed a breakage.
type FixedBy struct {
	// SegmentID is the segment that landed the fix.
	SegmentID int64 `json:"segment_id" required:"true" description:"Segment that landed the fix."`
	// Head is the target head after the fix landed.
	Head string `json:"head" required:"true" description:"Target head after the fix landed."`
}

// Event is one event on the wire, with payload fields flattened into the object.
type Event struct {
	// ID is the event cursor.
	ID int64 `json:"id" required:"true" description:"Event cursor."`
	// Type is the event type.
	Type string `json:"type" required:"true" description:"Event type."`
	// At is when the event occurred.
	At time.Time `json:"at" required:"true" description:"When the event occurred."`
	// Target is the target branch name.
	Target string `json:"target" required:"true" description:"Target branch name."`
	// SchemaVersion is the event payload schema major version.
	SchemaVersion int `json:"schema_version" required:"true" description:"Event payload schema major version."`

	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id,omitempty" description:"Segment identifier."`
	// Kind is the segment kind.
	Kind string `json:"kind,omitempty" description:"Segment kind."`
	// Branch is the segment branch name.
	Branch string `json:"branch,omitempty" description:"Segment branch name."`
	// Base is the segment base commit.
	Base string `json:"base,omitempty" description:"Segment base commit."`
	// Head is the segment head commit.
	Head string `json:"head,omitempty" description:"Segment head commit."`
	// Tag is the opaque caller tag.
	Tag string `json:"tag,omitempty" description:"Opaque caller tag."`
	// RequestedBy is the caller identifier.
	RequestedBy string `json:"requested_by,omitempty" description:"Caller identifier."`
	// Reason is the event reason.
	Reason string `json:"reason,omitempty" description:"Event reason."`
	// ReasonDetail is the free-form reason detail.
	ReasonDetail string `json:"reason_detail,omitempty" description:"Free-form reason detail."`
	// By is the actor that caused the event.
	By string `json:"by,omitempty" description:"Actor that caused the event."`
	// NextBase is the next base after the event.
	NextBase string `json:"next_base,omitempty" description:"Next base after the event."`
	// VoidedSegments are the voided segment identifiers.
	VoidedSegments []int64 `json:"voided_segments,omitempty" description:"Voided segment identifiers."`
	// RunIDs are the related GitHub run identifiers.
	RunIDs []int64 `json:"run_ids,omitempty" description:"Related GitHub run identifiers."`
	// RunID is the related GitHub run identifier.
	RunID int64 `json:"run_id,omitempty" description:"Related GitHub run identifier."`
	// RunURL is the related GitHub run URL.
	RunURL string `json:"run_url,omitempty" description:"Related GitHub run URL."`
	// Trigger is the run trigger: initial or retry.
	Trigger string `json:"trigger,omitempty" description:"Run trigger: initial or retry."`
	// StartedAt is the run start time.
	StartedAt time.Time `json:"started_at,omitzero" description:"Run start time."`
	// EndedAt is the run end time.
	EndedAt time.Time `json:"ended_at,omitzero" description:"Run end time."`
	// Verdict is the run verdict.
	Verdict string `json:"verdict,omitempty" description:"Run verdict."`
	// Conclusion is the run conclusion.
	Conclusion string `json:"conclusion,omitempty" description:"Run conclusion."`
	// FailedJobs are the failed job names.
	FailedJobs []string `json:"failed_jobs,omitempty" description:"Failed job names."`
	// FailedTests are the failed test names.
	FailedTests []string `json:"failed_tests,omitempty" description:"Failed test names."`
	// Failure is the failure evidence.
	Failure *FailureEvidence `json:"failure,omitempty" description:"Failure evidence."`
	// AcceptedFailure reports whether a failure was explicitly accepted.
	AcceptedFailure bool `json:"accepted_failure,omitempty" description:"Whether a failure was explicitly accepted."`
	// LandedAt is the landing time.
	LandedAt time.Time `json:"landed_at,omitzero" description:"Landing time."`
	// DurationSeconds is the duration in whole seconds.
	DurationSeconds int64 `json:"duration_seconds,omitempty" description:"Duration in whole seconds."`
	// Since is the start time of a breakage or pause.
	Since time.Time `json:"since,omitzero" description:"Start time of a breakage or pause."`
	// ClosedAt is the breakage close time.
	ClosedAt time.Time `json:"closed_at,omitzero" description:"Breakage close time."`
	// Failing lists the failed checks while broken.
	Failing []FailureCheck `json:"failing,omitempty" description:"Failed checks while broken."`
	// LastPassed is the last passing target head.
	LastPassed string `json:"last_passed,omitempty" description:"Last passing target head."`
	// FixedBy is the segment that fixed the breakage.
	FixedBy *FixedBy `json:"fixed_by,omitempty" description:"Segment that fixed the breakage."`
	// PreviousHead is the target head before an external change.
	PreviousHead string `json:"previous_head,omitempty" description:"Target head before an external change."`
	// NewHead is the target head after an external change.
	NewHead string `json:"new_head,omitempty" description:"Target head after an external change."`
	// LastHead is the last known target head when the target became missing.
	LastHead string `json:"last_head,omitempty" description:"Last known target head when the target became missing."`
}

type eventWireAlias Event

// MarshalJSON writes the envelope and every payload field documented for the event type, including zero values.
func (e Event) MarshalJSON() ([]byte, error) {
	if !documentedEventType(e.Type) {
		return json.Marshal(eventWireAlias(e))
	}
	base, err := json.Marshal(eventWireAlias(e))
	if err != nil {
		return nil, err
	}
	var fields map[string]any
	if err := json.Unmarshal(base, &fields); err != nil {
		return nil, err
	}
	add := func(key string, value any) {
		if _, exists := fields[key]; !exists {
			fields[key] = value
		}
	}
	switch e.Type {
	case "segment_accepted":
		add("segment_id", e.SegmentID)
		add("kind", e.Kind)
		add("branch", e.Branch)
		add("base", e.Base)
		add("head", e.Head)
		add("tag", e.Tag)
		add("requested_by", e.RequestedBy)
		if e.Kind == "urgent" {
			add("reason", e.Reason)
			add("voided_segments", eventInt64Array(e.VoidedSegments))
		}
	case "segment_retry_requested":
		add("segment_id", e.SegmentID)
		add("requested_by", e.RequestedBy)
		add("run_ids", eventInt64Array(e.RunIDs))
	case "run_started":
		add("segment_id", e.SegmentID)
		add("run_id", e.RunID)
		add("run_url", e.RunURL)
		add("trigger", e.Trigger)
		add("started_at", e.StartedAt)
	case "run_finished":
		add("segment_id", e.SegmentID)
		add("run_id", e.RunID)
		add("run_url", e.RunURL)
		add("verdict", e.Verdict)
		add("conclusion", e.Conclusion)
		add("started_at", e.StartedAt)
		add("ended_at", e.EndedAt)
		add("failed_jobs", eventStringArray(e.FailedJobs))
		add("failed_tests", eventStringArray(e.FailedTests))
	case "segment_failed":
		add("segment_id", e.SegmentID)
		add("run_ids", eventInt64Array(e.RunIDs))
		failure := FailureEvidence{}
		if e.Failure != nil {
			failure = *e.Failure
		}
		fields["failure"] = eventFailureEvidence(failure)
	case "segment_passed":
		add("segment_id", e.SegmentID)
		add("run_ids", eventInt64Array(e.RunIDs))
		add("accepted_failure", e.AcceptedFailure)
		add("reason", e.Reason)
	case "segment_voided":
		add("segment_id", e.SegmentID)
		add("branch", e.Branch)
		add("head", e.Head)
		add("reason", e.Reason)
		add("reason_detail", e.ReasonDetail)
		add("by", e.By)
		add("next_base", e.NextBase)
	case "segment_landed":
		add("segment_id", e.SegmentID)
		add("base", e.Base)
		add("head", e.Head)
		add("landed_at", e.LandedAt)
		add("duration_seconds", e.DurationSeconds)
	case "target_breakage_opened":
		add("since", e.Since)
		add("failing", eventFailureChecks(e.Failing))
		add("last_passed", e.LastPassed)
		if len(e.Failing) > 0 {
			fields["failing"] = eventFailureChecks(e.Failing)
		}
	case "target_breakage_closed":
		fixedBy := FixedBy{}
		if e.FixedBy != nil {
			fixedBy = *e.FixedBy
		}
		add("since", e.Since)
		add("closed_at", e.ClosedAt)
		fields["fixed_by"] = fixedBy
	case "target_paused":
		add("since", e.Since)
		add("reason", e.Reason)
		add("requested_by", e.RequestedBy)
	case "target_resumed":
		add("since", e.Since)
		add("reason", e.Reason)
		add("requested_by", e.RequestedBy)
	case "target_changed_externally":
		add("previous_head", e.PreviousHead)
		add("new_head", e.NewHead)
		add("voided_segments", eventInt64Array(e.VoidedSegments))
	case "target_missing":
		add("last_head", e.LastHead)
		add("voided_segments", eventInt64Array(e.VoidedSegments))
	}
	return json.Marshal(fields)
}

func documentedEventType(eventType string) bool {
	switch eventType {
	case "segment_accepted", "segment_retry_requested", "run_started", "run_finished",
		"segment_failed", "segment_passed", "segment_voided", "segment_landed",
		"target_breakage_opened", "target_breakage_closed", "target_paused",
		"target_resumed", "target_changed_externally", "target_missing":
		return true
	}
	return false
}

func eventInt64Array(values []int64) []int64 {
	if values == nil {
		return []int64{}
	}
	return values
}

func eventStringArray(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

func eventFailureChecks(checks []FailureCheck) []FailureCheck {
	if checks == nil {
		return []FailureCheck{}
	}
	out := make([]FailureCheck, len(checks))
	for i, check := range checks {
		if check.Tests == nil {
			check.Tests = []string{}
		}
		out[i] = check
	}
	return out
}

func eventFailureEvidence(failure FailureEvidence) FailureEvidence {
	diffFiles := failure.DiffFiles
	if diffFiles == nil {
		diffFiles = []string{}
	}
	return FailureEvidence{
		Checks:        eventFailureChecks(failure.Checks),
		DiffFiles:     diffFiles,
		DiffFileCount: failure.DiffFileCount,
		Attempts:      failure.Attempts,
	}
}

// SegmentAcceptedPayload is the payload of segment_accepted.
type SegmentAcceptedPayload struct {
	// Target is the target branch name.
	Target string `json:"target,omitempty" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" description:"Segment identifier."`
	// Kind is the segment kind.
	Kind string `json:"kind" description:"Segment kind."`
	// Branch is the segment branch name.
	Branch string `json:"branch" description:"Segment branch name."`
	// Base is the segment base commit.
	Base string `json:"base" description:"Segment base commit."`
	// Head is the segment head commit.
	Head string `json:"head" description:"Segment head commit."`
	// Tag is the opaque caller tag.
	Tag string `json:"tag,omitempty" description:"Opaque caller tag."`
	// RequestedBy is the caller identifier.
	RequestedBy string `json:"requested_by" description:"Caller identifier."`
	// Reason is the urgent insertion reason.
	Reason string `json:"reason,omitempty" description:"Urgent reason."`
	// VoidedSegments are the voided segment identifiers.
	VoidedSegments []int64 `json:"voided_segments,omitempty" description:"Voided segment identifiers."`
}

// SegmentRetryRequestedPayload is the payload of segment_retry_requested.
type SegmentRetryRequestedPayload struct {
	// Target is the target branch name.
	Target string `json:"target,omitempty" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" description:"Segment identifier."`
	// RequestedBy is the caller identifier.
	RequestedBy string `json:"requested_by" description:"Caller identifier."`
	// RunIDs are the runs requested to rerun.
	RunIDs []int64 `json:"run_ids" description:"Runs requested to rerun."`
}

// RunStartedPayload is the payload of run_started.
type RunStartedPayload struct {
	// Target is the target branch name.
	Target string `json:"target,omitempty" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" description:"Segment identifier."`
	// RunID is the GitHub run identifier.
	RunID int64 `json:"run_id" description:"GitHub run identifier."`
	// RunURL is the GitHub run URL.
	RunURL string `json:"run_url" description:"GitHub run URL."`
	// Trigger is the run trigger.
	Trigger string `json:"trigger" enum:"initial,retry" description:"Run trigger."`
	// StartedAt is the GitHub run start time.
	StartedAt time.Time `json:"started_at" description:"GitHub run start time."`
}

// RunFinishedPayload is the payload of run_finished.
type RunFinishedPayload struct {
	// Target is the target branch name.
	Target string `json:"target,omitempty" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" description:"Segment identifier."`
	// RunID is the GitHub run identifier.
	RunID int64 `json:"run_id" description:"GitHub run identifier."`
	// RunURL is the GitHub run URL.
	RunURL string `json:"run_url" description:"GitHub run URL."`
	// Verdict is the run verdict.
	Verdict string `json:"verdict" enum:"passed,failed,other" description:"Run verdict."`
	// Conclusion is the GitHub run conclusion.
	Conclusion string `json:"conclusion" description:"GitHub run conclusion."`
	// StartedAt is the GitHub run start time.
	StartedAt time.Time `json:"started_at" description:"GitHub run start time."`
	// EndedAt is the GitHub run end time.
	EndedAt time.Time `json:"ended_at" description:"GitHub run end time."`
	// FailedJobs are the failed job names.
	FailedJobs []string `json:"failed_jobs" description:"Failed job names."`
	// FailedTests are the failed test names.
	FailedTests []string `json:"failed_tests" description:"Failed test names."`
}

// SegmentFailedPayload is the payload of segment_failed.
type SegmentFailedPayload struct {
	// Target is the target branch name.
	Target string `json:"target,omitempty" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" description:"Segment identifier."`
	// RunIDs are the related GitHub run identifiers.
	RunIDs []int64 `json:"run_ids" description:"Related GitHub run identifiers."`
	// Failure is the failure evidence.
	Failure FailureEvidence `json:"failure" description:"Failure evidence."`
}

// SegmentPassedPayload is the payload of segment_passed.
type SegmentPassedPayload struct {
	// Target is the target branch name.
	Target string `json:"target,omitempty" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" description:"Segment identifier."`
	// RunIDs are the related GitHub run identifiers.
	RunIDs []int64 `json:"run_ids" description:"Related GitHub run identifiers."`
	// AcceptedFailure reports whether a failure was explicitly accepted.
	AcceptedFailure bool `json:"accepted_failure" description:"Whether a failure was explicitly accepted."`
	// Reason is the acceptance reason.
	Reason string `json:"reason,omitempty" description:"Acceptance reason."`
}

// SegmentVoidedPayload is the payload of segment_voided.
type SegmentVoidedPayload struct {
	// Target is the target branch name.
	Target string `json:"target,omitempty" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" description:"Segment identifier."`
	// Branch is the segment branch name.
	Branch string `json:"branch" description:"Segment branch name."`
	// Head is the segment head commit.
	Head string `json:"head" description:"Segment head commit."`
	// Reason is the void reason.
	Reason string `json:"reason" enum:"cancelled,superseded,timeout,target_changed,urgent_insert,branch_changed,target_missing" description:"Void reason."`
	// ReasonDetail is the free-form reason detail; empty for automatic paths.
	ReasonDetail string `json:"reason_detail" description:"Free-form reason detail; empty for automatic paths."`
	// By is the actor that caused the void.
	By string `json:"by" description:"Actor that caused the void."`
	// NextBase is the final next base after the cascade.
	NextBase string `json:"next_base" description:"Final next base after the cascade."`
}

// SegmentLandedPayload is the payload of segment_landed.
type SegmentLandedPayload struct {
	// Target is the target branch name.
	Target string `json:"target,omitempty" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// SegmentID is the segment identifier.
	SegmentID int64 `json:"segment_id" description:"Segment identifier."`
	// Base is the landed base commit.
	Base string `json:"base" description:"Landed base commit."`
	// Head is the landed head commit.
	Head string `json:"head" description:"Landed head commit."`
	// LandedAt is the landing time.
	LandedAt time.Time `json:"landed_at" description:"Landing time."`
	// DurationSeconds is the duration from acceptance to landing in whole seconds.
	DurationSeconds int64 `json:"duration_seconds" description:"Duration from acceptance to landing in whole seconds."`
}

// TargetBreakageOpenedPayload is the payload of target_breakage_opened.
type TargetBreakageOpenedPayload struct {
	// Target is the target branch name.
	Target string `json:"target" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// Since is when the breakage opened.
	Since time.Time `json:"since" description:"When the breakage opened."`
	// Failing lists the failed target checks.
	Failing []FailureCheck `json:"failing" description:"Failed target checks."`
	// LastPassed is the last passing target head.
	LastPassed string `json:"last_passed" description:"Last passing target head."`
}

// TargetBreakageClosedPayload is the payload of target_breakage_closed.
type TargetBreakageClosedPayload struct {
	// Target is the target branch name.
	Target string `json:"target" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// Since is when the breakage opened.
	Since time.Time `json:"since" description:"When the breakage opened."`
	// ClosedAt is when the breakage closed.
	ClosedAt time.Time `json:"closed_at" description:"When the breakage closed."`
	// FixedBy is the segment that fixed the breakage.
	FixedBy FixedBy `json:"fixed_by" description:"Segment that fixed the breakage."`
}

// TargetPausedPayload is the payload of target_paused.
type TargetPausedPayload struct {
	// Target is the target branch name.
	Target string `json:"target" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// Since is when the pause started.
	Since time.Time `json:"since" description:"When the pause started."`
	// Reason is the pause reason.
	Reason string `json:"reason" description:"Pause reason."`
	// RequestedBy is the caller identifier.
	RequestedBy string `json:"requested_by" description:"Caller identifier."`
}

// TargetResumedPayload is the payload of target_resumed.
type TargetResumedPayload struct {
	// Target is the target branch name.
	Target string `json:"target" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// Since is the start time of the pause being resumed.
	Since time.Time `json:"since" description:"Start time of the pause being resumed."`
	// Reason is the resume reason.
	Reason string `json:"reason,omitempty" description:"Resume reason."`
	// RequestedBy is the caller identifier.
	RequestedBy string `json:"requested_by" description:"Caller identifier."`
}

// TargetChangedExternallyPayload is the payload of target_changed_externally.
type TargetChangedExternallyPayload struct {
	// Target is the target branch name.
	Target string `json:"target" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// PreviousHead is the target head before the external change.
	PreviousHead string `json:"previous_head" description:"Target head before the external change."`
	// NewHead is the target head after the external change.
	NewHead string `json:"new_head" description:"Target head after the external change."`
	// VoidedSegments are the voided segment identifiers.
	VoidedSegments []int64 `json:"voided_segments" description:"Voided segment identifiers."`
}

// TargetMissingPayload is the payload of target_missing.
type TargetMissingPayload struct {
	// Target is the target branch name.
	Target string `json:"target" description:"Target branch name."`
	// SchemaVersion is the payload schema version.
	SchemaVersion int `json:"schema_version,omitempty" description:"Payload schema version."`
	// LastHead is the last known target head.
	LastHead string `json:"last_head" description:"Last known target head."`
	// VoidedSegments are the voided segment identifiers.
	VoidedSegments []int64 `json:"voided_segments" description:"Voided segment identifiers."`
}
