// Package observe provides the read-only observation surface, projecting train
// operations into views, change pages, reports and metrics.
package observe

import (
	"encoding/json"
	"time"
)

// Cursor is an opaque event position exchanged by observe change pages.
type Cursor int64

// Change is one event in a change page with its observe envelope.
type Change struct {
	// Cursor is the event identifier.
	Cursor Cursor `json:"cursor" required:"true"`
	// Schema is the envelope schema version.
	Schema string `json:"schema" required:"true"`
	// Type is the event type.
	Type string `json:"type" required:"true"`
	// At is the event time.
	At time.Time `json:"at" required:"true"`
	// Target is the target branch name from the request path.
	Target string `json:"target" required:"true"`
	// SegmentID is the segment identifier for segment events, or nil for target events.
	SegmentID *int64 `json:"segment_id" nullable:"true" required:"true"`
	// Known reports whether the event type is part of the supported event schema.
	Known bool `json:"known" required:"true"`
	// Payload carries the event fields, including schema_version.
	Payload map[string]any `json:"payload" required:"true"`
}

// ChangePage is one cursor increment response.
type ChangePage struct {
	// Schema is the change page schema version.
	Schema string `json:"schema" required:"true"`
	// Cursor is the requested cursor, or the latest cursor when none was requested.
	Cursor Cursor `json:"cursor" required:"true"`
	// NextCursor is the cursor to continue from.
	NextCursor Cursor `json:"next_cursor" required:"true"`
	// HasMore reports whether unreturned events remain.
	HasMore bool `json:"has_more" required:"true"`
	// EventSchema is the schema of an unsupported event, or nil when none was met.
	EventSchema *string `json:"event_schema" nullable:"true" required:"true"`
	// SupportedSchema is the event schema version this service supports.
	SupportedSchema string `json:"supported_schema" required:"true"`
	// UnsupportedEventID is the identifier of an unsupported event, or nil.
	UnsupportedEventID *int64 `json:"unsupported_event_id" nullable:"true" required:"true"`
	// Events are the compatible events in ascending cursor order.
	Events []Change `json:"events" required:"true"`
}

// TrainView is a target's current train projection.
type TrainView struct {
	// Schema is the train view schema version.
	Schema string `json:"schema" required:"true"`
	// Target is the target branch name.
	Target string `json:"target" required:"true"`
	// Cursor is the target's event cursor.
	Cursor int64 `json:"cursor" required:"true"`
	// ObservedAt is the snapshot time.
	ObservedAt time.Time `json:"observed_at" required:"true"`
	// Head is the target head commit.
	Head string `json:"head" required:"true"`
	// NextBase is the next base commit for a segment.
	NextBase string `json:"next_base" required:"true"`
	// Phase is the target's display phase.
	Phase string `json:"phase" required:"true"`
	// Segments are the unlanded segments in acceptance order.
	Segments []SegmentView `json:"segments" required:"true"`
	// Breakage describes an open breakage, or nil when the target is healthy.
	Breakage *BreakageView `json:"breakage" nullable:"true" required:"true"`
	// Paused describes a manual pause, or nil when the target is not paused.
	Paused *PausedView `json:"paused" nullable:"true" required:"true"`
	// Resources are the resource views ordered by kind and pool.
	Resources []ResourceView `json:"resources" required:"true"`
}

// SegmentView is one unlanded segment in a train view.
type SegmentView struct {
	// ID is the segment identifier and acceptance order.
	ID int64 `json:"id" required:"true"`
	// Position is the one-based position among unlanded segments.
	Position int `json:"position" required:"true"`
	// Kind is segment or urgent.
	Kind string `json:"kind" required:"true"`
	// Branch is the segment branch name.
	Branch string `json:"branch" required:"true"`
	// Base is the segment base commit.
	Base string `json:"base" required:"true"`
	// Head is the segment head commit.
	Head string `json:"head" required:"true"`
	// State is the segment state.
	State string `json:"state" required:"true"`
	// Phase is the segment display phase.
	Phase string `json:"phase" required:"true"`
	// Tag is the opaque caller tag.
	Tag string `json:"tag" required:"true"`
	// RequestedBy identifies the caller.
	RequestedBy string `json:"requested_by" required:"true"`
	// AcceptedAt is when the segment was accepted.
	AcceptedAt time.Time `json:"accepted_at" required:"true"`
	// AgeSeconds is the non-negative age of the segment.
	AgeSeconds int64 `json:"age_seconds" required:"true"`
	// Blocker describes why the segment cannot advance.
	Blocker BlockerView `json:"blocker" required:"true"`
	// Failure preserves the failure evidence as raw JSON, or null.
	Failure json.RawMessage `json:"failure" required:"true"`
}

// BlockerView is the blocking reason and raw detail of a segment.
type BlockerView struct {
	// Reason is the blocking reason code.
	Reason string `json:"reason" required:"true"`
	// Detail preserves the raw blocker detail JSON, or null.
	Detail json.RawMessage `json:"detail" required:"true"`
}

// ResourceView is one resource pool's availability.
type ResourceView struct {
	// Pool is the runner label or hosted.
	Pool string `json:"pool" required:"true"`
	// Kind is self-hosted or hosted.
	Kind string `json:"kind" required:"true"`
	// Online is the online self-hosted runner count.
	Online int `json:"online" required:"true"`
	// Busy is the busy self-hosted runner count.
	Busy int `json:"busy" required:"true"`
	// Pending is the count of unseen reservations.
	Pending int `json:"pending" required:"true"`
	// MaxConcurrentJobs is the hosted concurrency limit, or nil.
	MaxConcurrentJobs *int `json:"max_concurrent_jobs" nullable:"true" required:"true"`
	// InProgress is the hosted in-progress job count.
	InProgress int `json:"in_progress" required:"true"`
	// Available is the remaining capacity, or nil when unbounded.
	Available *int `json:"available" nullable:"true" required:"true"`
}

// BreakageView describes an open target breakage.
type BreakageView struct {
	// Since is when the breakage opened.
	Since time.Time `json:"since" required:"true"`
	// Failing preserves the failing checks as raw JSON.
	Failing json.RawMessage `json:"failing" required:"true"`
	// LastPassed is the last target head whose checks passed, or nil.
	LastPassed *string `json:"last_passed" nullable:"true" required:"true"`
}

// PausedView describes a manual target pause.
type PausedView struct {
	// Since is when the target was paused.
	Since time.Time `json:"since" required:"true"`
	// Reason is the pause reason.
	Reason string `json:"reason" required:"true"`
}

// FleetView is the summary of all known targets.
type FleetView struct {
	// Schema is the fleet view schema version.
	Schema string `json:"schema" required:"true"`
	// Targets are the target summaries ordered by target name.
	Targets []FleetEntry `json:"targets" required:"true"`
}

// FleetEntry is one target's summary in a fleet view.
type FleetEntry struct {
	// Target is the target branch name.
	Target string `json:"target" required:"true"`
	// Source is configured or implicit.
	Source string `json:"source" required:"true"`
	// Phase is the target phase, or unknown when the read failed.
	Phase string `json:"phase" required:"true"`
	// Cursor is the target's current event cursor.
	Cursor int64 `json:"cursor" required:"true"`
	// Head is the target head commit.
	Head string `json:"head" required:"true"`
	// NextBase is the next base commit.
	NextBase string `json:"next_base" required:"true"`
	// OpenSegments is the number of unlanded segments.
	OpenSegments int `json:"open_segments" required:"true"`
	// FailedSegments is the number of failed unlanded segments.
	FailedSegments int `json:"failed_segments" required:"true"`
	// Broken reports whether the target is broken.
	Broken bool `json:"broken" required:"true"`
	// Paused reports whether the target is manually paused.
	Paused bool `json:"paused" required:"true"`
	// ObservedAt is the snapshot time.
	ObservedAt time.Time `json:"observed_at" required:"true"`
}

// ReportView is a single-target or cross-target report.
type ReportView struct {
	// Schema is the report schema version.
	Schema string `json:"schema" required:"true"`
	// From is the earliest report boundary.
	From time.Time `json:"from" required:"true"`
	// To is the latest report boundary.
	To time.Time `json:"to" required:"true"`
	// Targets are the per-target reports ordered by target name.
	Targets []TargetReport `json:"targets" required:"true"`
	// Total holds the aggregate totals.
	Total ReportTotals `json:"total" required:"true"`
	// Errors holds the failures of individual targets.
	Errors []ReportError `json:"errors" required:"true"`
}

// TargetReport is one target's report projection.
type TargetReport struct {
	// Target is the target branch name.
	Target string `json:"target" required:"true"`
	// Landed are the landed segments.
	Landed []reportLanded `json:"landed" required:"true"`
	// Voided are the voided segments.
	Voided []reportVoided `json:"voided" required:"true"`
	// Checks are the check run statistics.
	Checks reportChecks `json:"checks" required:"true"`
	// Rates are the landing and first-pass statistics.
	Rates reportRates `json:"rates" required:"true"`
	// Breakages are the breakage periods.
	Breakages []reportBreakage `json:"breakages" required:"true"`
	// Retries is the accepted retry count in the window.
	Retries int `json:"retries" required:"true"`
	// UrgentInserts is the urgent segment acceptance count in the window.
	UrgentInserts int `json:"urgent_inserts" required:"true"`
	// Performance preserves the raw performance object.
	Performance json.RawMessage `json:"performance" required:"true"`
	// HasMore preserves the raw truncation flags object.
	HasMore json.RawMessage `json:"has_more" required:"true"`
}

type reportLanded struct {
	SegmentID       int64     `json:"segment_id" required:"true"`
	Tag             string    `json:"tag" required:"true"`
	Base            string    `json:"base" required:"true"`
	Head            string    `json:"head" required:"true"`
	LandedAt        time.Time `json:"landed_at" required:"true"`
	DurationSeconds int64     `json:"duration_seconds" required:"true"`
}

type reportVoided struct {
	SegmentID    int64     `json:"segment_id" required:"true"`
	Tag          string    `json:"tag" required:"true"`
	Reason       string    `json:"reason" required:"true"`
	ReasonDetail string    `json:"reason_detail" required:"true"`
	VoidedAt     time.Time `json:"voided_at" required:"true"`
}

type reportChecks struct {
	Runs             int   `json:"runs" required:"true"`
	Passed           int   `json:"passed" required:"true"`
	Failed           int   `json:"failed" required:"true"`
	MedianRunSeconds int64 `json:"median_run_seconds" required:"true"`
}

type reportRates struct {
	FirstPass               *float64 `json:"first_pass,omitempty"`
	FirstPassNumerator      int      `json:"first_pass_numerator" required:"true"`
	FirstPassDenominator    int      `json:"first_pass_denominator" required:"true"`
	MedianTimeToLandSeconds int64    `json:"median_time_to_land_seconds" required:"true"`
}

type reportBreakage struct {
	Since    time.Time       `json:"since" required:"true"`
	Failing  json.RawMessage `json:"failing" required:"true"`
	ClosedAt *time.Time      `json:"closed_at,omitempty"`
}

// ReportTotals aggregates the per-target reports.
type ReportTotals struct {
	// Landed is the sum of landed segments.
	Landed int `json:"landed" required:"true"`
	// VoidedByReason counts voided segments by reason.
	VoidedByReason map[string]int `json:"voided_by_reason" required:"true"`
	// CheckRuns is the sum of check runs.
	CheckRuns int `json:"check_runs" required:"true"`
	// CheckPassed is the sum of passed check runs.
	CheckPassed int `json:"check_passed" required:"true"`
	// CheckFailed is the sum of failed check runs.
	CheckFailed int `json:"check_failed" required:"true"`
	// FirstPass is the weighted first-pass ratio, omitted when the denominator is zero.
	FirstPass *float64 `json:"first_pass,omitempty"`
	// FirstPassNumerator is the sum of first-pass numerators.
	FirstPassNumerator int `json:"first_pass_numerator" required:"true"`
	// FirstPassDenominator is the sum of first-pass denominators.
	FirstPassDenominator int `json:"first_pass_denominator" required:"true"`
	// MedianTimeToLandSeconds is the median across all landed durations.
	MedianTimeToLandSeconds int64 `json:"median_time_to_land_seconds" required:"true"`
	// OpenBreakages is the number of breakages without a close time.
	OpenBreakages int `json:"open_breakages" required:"true"`
	// BreakageSeconds is the total duration of closed breakages.
	BreakageSeconds int64 `json:"breakage_seconds" required:"true"`
	// Retries is the sum of retry counts.
	Retries int `json:"retries" required:"true"`
	// UrgentInserts is the sum of urgent insert counts.
	UrgentInserts int `json:"urgent_inserts" required:"true"`
}

// ReportError is one target's read failure inside a report.
type ReportError struct {
	// Target is the failing target branch name.
	Target string `json:"target" required:"true"`
	// Cause is the sanitized failure text.
	Cause string `json:"cause" required:"true"`
}
