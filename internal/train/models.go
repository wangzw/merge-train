package train

import "time"

type targetRow struct {
	Repo             string     `gorm:"column:repo"`
	Target           string     `gorm:"column:target"`
	TargetHead       string     `gorm:"column:target_head"`
	NextBase         string     `gorm:"column:next_base"`
	LastLandedHead   string     `gorm:"column:last_landed_head"`
	LastCursor       int64      `gorm:"column:last_cursor"`
	CleanedEventID   int64      `gorm:"column:cleaned_event_id"`
	ObservedAt       *time.Time `gorm:"column:observed_at"`
	InvalidAt        *time.Time `gorm:"column:invalid_at"`
	BrokenAt         *time.Time `gorm:"column:broken_at"`
	BrokenHead       string     `gorm:"column:broken_head"`
	BrokenDetail     string     `gorm:"column:broken_detail"`
	BrokenLastPassed string     `gorm:"column:broken_last_passed"`
	FixSegmentID     *int64     `gorm:"column:fix_segment_id"`
	Paused           bool       `gorm:"column:paused"`
	PausedSince      *time.Time `gorm:"column:paused_since"`
	PausedReason     string     `gorm:"column:paused_reason"`
	Updated          time.Time  `gorm:"column:updated"`
}

// TableName returns the targets table name.
func (targetRow) TableName() string { return "targets" }

type segmentRow struct {
	ID              int64      `gorm:"column:id;primaryKey;autoIncrement"`
	Repo            string     `gorm:"column:repo"`
	Target          string     `gorm:"column:target"`
	Branch          string     `gorm:"column:branch"`
	Kind            string     `gorm:"column:kind"`
	Base            string     `gorm:"column:base"`
	Head            string     `gorm:"column:head"`
	Tag             string     `gorm:"column:tag"`
	RequestedBy     string     `gorm:"column:requested_by"`
	State           string     `gorm:"column:state"`
	CheckPR         *int       `gorm:"column:check_pr"`
	AcceptedAt      time.Time  `gorm:"column:accepted_at"`
	Ended           *time.Time `gorm:"column:ended"`
	Why             string     `gorm:"column:why"`
	AcceptedFailure bool       `gorm:"column:accepted_failure"`
	AcceptReason    string     `gorm:"column:accept_reason"`
	FailedAt        *time.Time `gorm:"column:failed_at"`
	DiffFiles       string     `gorm:"column:diff_files"`
	CheckWaitCount  int        `gorm:"column:check_wait_count"`
	CheckWaitNames  string     `gorm:"column:check_wait_names"`
}

// TableName returns the segments table name.
func (segmentRow) TableName() string { return "segments" }

type runRow struct {
	ID          int64      `gorm:"column:id;primaryKey;autoIncrement"`
	SegmentID   int64      `gorm:"column:segment_id"`
	GitHubRunID int64      `gorm:"column:github_run_id"`
	RunAttempt  int        `gorm:"column:run_attempt"`
	URL         string     `gorm:"column:url"`
	Started     *time.Time `gorm:"column:started"`
	Ended       *time.Time `gorm:"column:ended"`
	Verdict     string     `gorm:"column:verdict"`
	DemandJSON  string     `gorm:"column:demand_json"`
	Conclusion  string     `gorm:"column:conclusion"`
	FailedJobs  string     `gorm:"column:failed_jobs"`
	FailedTests string     `gorm:"column:failed_tests"`
}

// TableName returns the runs table name.
func (runRow) TableName() string { return "runs" }

type actionRow struct {
	ID       int64      `gorm:"column:id;primaryKey;autoIncrement"`
	Repo     string     `gorm:"column:repo"`
	Target   string     `gorm:"column:target"`
	Kind     string     `gorm:"column:kind"`
	Intent   string     `gorm:"column:intent"`
	Result   string     `gorm:"column:result"`
	Status   string     `gorm:"column:status"`
	Created  time.Time  `gorm:"column:created"`
	Finished *time.Time `gorm:"column:finished"`
}

// TableName returns the actions table name.
func (actionRow) TableName() string { return "actions" }

type eventRow struct {
	ID      int64     `gorm:"column:id;primaryKey;autoIncrement"`
	Repo    string    `gorm:"column:repo"`
	Target  string    `gorm:"column:target"`
	At      time.Time `gorm:"column:at"`
	Type    string    `gorm:"column:type"`
	Payload string    `gorm:"column:payload"`
}

// TableName returns the events table name.
func (eventRow) TableName() string { return "events" }
