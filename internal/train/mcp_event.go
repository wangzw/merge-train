package train

import (
	"encoding/json"

	"github.com/vislake/speed/pkg/mcp/events"
)

const eventPayloadMaxBytes = 16 * 1024

var trainEventType = events.Type{
	Name:  "train.event",
	Title: "Train event",
	Description: "One persisted event of a target, in the same order and with the same position as " +
		"train.events. A subscription names one target and may narrow events by segment_id and types. " +
		"Payloads over 16 KiB arrive trimmed with details_omitted set; read the full event through " +
		"train.events by its id. Event id and cursor are the decimal events.id value, which is global " +
		"across targets and survives restarts.",
	Servers:   []string{"train"},
	Arguments: json.RawMessage(trainEventArgumentsSchema),
	Payload:   json.RawMessage(trainEventPayloadSchema),
	Guard:     "train.status",
}

const trainEventArgumentsSchema = `{
  "type": "object",
  "properties": {
    "target": {
      "type": "string",
      "minLength": 1,
      "description": "Target branch name; a slash is written as ~ in the path."
    },
    "segment_id": {
      "type": "integer",
      "minimum": 1,
      "description": "Only events whose own segment_id equals this value; target-level events are excluded."
    },
    "types": {
      "type": "array",
      "minItems": 1,
      "uniqueItems": true,
      "items": {
        "type": "string",
        "enum": [
          "segment_accepted", "segment_retry_requested", "run_started",
          "run_finished", "segment_failed", "segment_passed",
          "segment_voided", "segment_landed", "target_breakage_opened",
          "target_breakage_closed", "target_paused", "target_resumed",
          "target_changed_externally", "target_missing"
        ]
      },
      "description": "Only these event types; absent means every type."
    }
  },
  "required": ["target"],
  "additionalProperties": false
}`

const trainEventPayloadSchema = `{
  "type": "object",
  "description": "One persisted merge-train event, matching an item returned by train.events. When the full event exceeds 16 KiB, only bounded fields are kept and details_omitted is true; read the full event through train.events by its id.",
  "properties": {
    "id": {"type": "integer", "format": "int64", "description": "Event cursor."},
    "type": {"type": "string", "enum": [
      "segment_accepted", "segment_retry_requested", "run_started",
      "run_finished", "segment_failed", "segment_passed",
      "segment_voided", "segment_landed", "target_breakage_opened",
      "target_breakage_closed", "target_paused", "target_resumed",
      "target_changed_externally", "target_missing"
    ], "description": "Event type."},
    "at": {"type": "string", "format": "date-time", "description": "When the event occurred."},
    "target": {"type": "string", "description": "Target branch name."},
    "schema_version": {"type": "integer", "description": "Event payload schema major version."},
    "segment_id": {"type": "integer", "format": "int64", "description": "Segment identifier."},
    "kind": {"type": "string", "description": "Segment kind."},
    "branch": {"type": "string", "description": "Segment branch name."},
    "base": {"type": "string", "description": "Segment base commit."},
    "head": {"type": "string", "description": "Segment head commit."},
    "tag": {"type": "string", "description": "Opaque caller tag."},
    "requested_by": {"type": "string", "description": "Caller identifier."},
    "reason": {"type": "string", "description": "Event reason."},
    "reason_detail": {"type": "string", "description": "Free-form reason detail."},
    "by": {"type": "string", "description": "Actor that caused the event."},
    "next_base": {"type": "string", "description": "Next base after the event."},
    "voided_segments": {"type": "array", "items": {"type": "integer", "format": "int64"}, "description": "Voided segment identifiers."},
    "run_ids": {"type": "array", "items": {"type": "integer", "format": "int64"}, "description": "Related GitHub run identifiers."},
    "run_id": {"type": "integer", "format": "int64", "description": "Related GitHub run identifier."},
    "run_url": {"type": "string", "description": "Related GitHub run URL."},
    "trigger": {"type": "string", "description": "Run trigger: initial or retry."},
    "started_at": {"type": "string", "format": "date-time", "description": "Run start time."},
    "ended_at": {"type": "string", "format": "date-time", "description": "Run end time."},
    "verdict": {"type": "string", "description": "Run verdict."},
    "conclusion": {"type": "string", "description": "Run conclusion."},
    "failed_jobs": {"type": "array", "items": {"type": "string"}, "description": "Failed job names."},
    "failed_tests": {"type": "array", "items": {"type": "string"}, "description": "Failed test names."},
    "failure": {"$ref": "#/$defs/FailureEvidence", "description": "Failure evidence."},
    "accepted_failure": {"type": "boolean", "description": "Whether a failure was explicitly accepted."},
    "landed_at": {"type": "string", "format": "date-time", "description": "Landing time."},
    "duration_seconds": {"type": "integer", "format": "int64", "description": "Duration in whole seconds."},
    "since": {"type": "string", "format": "date-time", "description": "Start time of a breakage or pause."},
    "closed_at": {"type": "string", "format": "date-time", "description": "Breakage close time."},
    "failing": {"type": "array", "items": {"$ref": "#/$defs/FailureCheck"}, "description": "Failed checks while broken."},
    "last_passed": {"type": "string", "description": "Last passing target head."},
    "fixed_by": {"$ref": "#/$defs/FixedBy", "description": "Segment that fixed the breakage."},
    "previous_head": {"type": "string", "description": "Target head before an external change."},
    "new_head": {"type": "string", "description": "Target head after an external change."},
    "last_head": {"type": "string", "description": "Last known target head when the target became missing."},
    "details_omitted": {"type": "boolean", "description": "True only on a trimmed payload whose details were omitted; it is not stored and does not appear in train.events."}
  },
  "required": ["id", "type", "at", "target", "schema_version"],
  "$defs": {
    "FailureCheck": {
      "type": "object",
      "properties": {
        "check": {"type": "string", "description": "Check name."},
        "app_id": {"type": "integer", "format": "int64", "description": "GitHub App identifier; zero when not bound."},
        "source": {"type": "string", "enum": ["check_run", "commit_status"], "description": "Source of the failure."},
        "run_id": {"type": ["null", "integer"], "description": "GitHub workflow run identifier, or null."},
        "job": {"type": ["null", "string"], "description": "Failed job name, or null."},
        "tests": {"type": "array", "items": {"type": "string"}, "description": "Failed test names extracted from the job log."},
        "conclusion": {"type": ["null", "string"], "description": "Check conclusion, or null for a commit status."},
        "state": {"type": ["null", "string"], "description": "Commit status state, or null for a check run."},
        "log_url": {"type": ["null", "string"], "description": "Link to the job log, or null."},
        "target_url": {"type": ["null", "string"], "description": "Link to the commit status target, or null."}
      },
      "required": ["check", "app_id", "source", "run_id", "job", "tests", "conclusion", "state", "log_url", "target_url"]
    },
    "FailureEvidence": {
      "type": "object",
      "properties": {
        "checks": {"type": "array", "items": {"$ref": "#/$defs/FailureCheck"}, "description": "Failed required checks."},
        "diff_files": {"type": "array", "items": {"type": "string"}, "description": "Changed files relative to base, capped for events."},
        "diff_file_count": {"type": "integer", "description": "Total changed files before capping."},
        "attempts": {"type": "integer", "description": "Number of check attempts observed."}
      },
      "required": ["checks", "diff_files", "diff_file_count", "attempts"]
    },
    "FixedBy": {
      "type": "object",
      "properties": {
        "segment_id": {"type": "integer", "format": "int64", "description": "Segment that landed the fix."},
        "head": {"type": "string", "description": "Target head after the fix landed."}
      },
      "required": ["segment_id", "head"]
    }
  }
}`

var trainEventTrimKeep = map[string]struct{}{
	"id": {}, "type": {}, "at": {}, "target": {}, "schema_version": {},
	"segment_id": {}, "kind": {}, "branch": {}, "head": {}, "reason": {},
	"next_base": {}, "landed_at": {}, "duration_seconds": {}, "accepted_failure": {},
	"fixed_by": {},
}

func trainEventPayload(event Event) (json.RawMessage, error) {
	full, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}
	if len(full) <= eventPayloadMaxBytes {
		return full, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(full, &fields); err != nil {
		return nil, err
	}
	trimmed := make(map[string]json.RawMessage, len(trainEventTrimKeep)+1)
	for name := range trainEventTrimKeep {
		if value, ok := fields[name]; ok {
			trimmed[name] = value
		}
	}
	trimmed["details_omitted"] = json.RawMessage("true")
	return json.Marshal(trimmed)
}
