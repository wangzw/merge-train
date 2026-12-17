package train

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db/sqlite"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/mcp/events"
	"github.com/vislake/speed/pkg/mcp/manifest"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func resolveTrainEventSchema(t *testing.T, raw json.RawMessage) *jsonschema.Resolved {
	t.Helper()
	var schema jsonschema.Schema
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatalf("decoding schema %s: %v", raw, err)
	}
	resolved, err := schema.Resolve(&jsonschema.ResolveOptions{ValidateDefaults: true})
	if err != nil {
		t.Fatalf("resolving schema %s: %v", raw, err)
	}
	return resolved
}

func validateTrainEventJSON(t *testing.T, resolved *jsonschema.Resolved, raw []byte) error {
	t.Helper()
	var instance any
	if err := json.Unmarshal(raw, &instance); err != nil {
		t.Fatalf("decoding instance %s: %v", raw, err)
	}
	return resolved.Validate(instance)
}

func validateTrainEventValue(t *testing.T, resolved *jsonschema.Resolved, value any) error {
	t.Helper()
	return resolved.Validate(value)
}

func openTrainEventStream(t *testing.T, env *readOnlyTestEnv, arguments string) *trainEventStream {
	t.Helper()
	source := &trainEventSource{svc: env.svc}
	stream, err := source.Open(context.Background(), events.Caller{}, json.RawMessage(arguments))
	if err != nil {
		t.Fatalf("Open(%s): %v", arguments, err)
	}
	ts, ok := stream.(*trainEventStream)
	if !ok {
		t.Fatalf("Open returned %T, want *trainEventStream", stream)
	}
	t.Cleanup(ts.Close)
	return ts
}

func seedTrainEvents(t *testing.T, env *readOnlyTestEnv, target string, drafts ...EventDraft) []Event {
	t.Helper()
	seeded, _ := storeTestAppend(t, env.db, env.svc.store, env.repo, target, drafts...)
	return seeded
}

func pausedDraft(at time.Time, reason string) EventDraft {
	return EventDraft{
		Type:    "target_paused",
		At:      at,
		Payload: map[string]any{"reason": reason, "requested_by": "tester"},
	}
}

func draftForEventType(eventType string, at time.Time, segmentID int64) EventDraft {
	payload := map[string]any{}
	if segmentID > 0 {
		payload["segment_id"] = segmentID
	}
	switch eventType {
	case "segment_accepted":
		payload["kind"] = "segment"
		payload["branch"] = "train/main/test"
		payload["base"] = "base"
		payload["head"] = "head"
		payload["tag"] = "tag"
		payload["requested_by"] = "tester"
	case "segment_retry_requested":
		payload["requested_by"] = "tester"
		payload["run_ids"] = []int64{10}
	case "run_started":
		payload["run_id"] = 10
		payload["run_url"] = "https://example.test/runs/10"
		payload["trigger"] = "initial"
		payload["started_at"] = at
	case "run_finished":
		payload["run_id"] = 10
		payload["run_url"] = "https://example.test/runs/10"
		payload["verdict"] = "passed"
		payload["conclusion"] = "success"
		payload["started_at"] = at
		payload["ended_at"] = at
		payload["failed_jobs"] = []string{}
		payload["failed_tests"] = []string{}
	case "segment_failed":
		payload["run_ids"] = []int64{10}
		payload["failure"] = FailureEvidence{
			Checks: []FailureCheck{{
				Check:  "check",
				AppID:  1,
				Source: "check_run",
				Tests:  []string{"TestExample"},
			}},
			DiffFiles:     []string{"internal/train/example.go"},
			DiffFileCount: 1,
			Attempts:      1,
		}
	case "segment_passed":
		payload["run_ids"] = []int64{10}
		payload["accepted_failure"] = false
		payload["reason"] = ""
	case "segment_voided":
		payload["branch"] = "train/main/test"
		payload["head"] = "head"
		payload["reason"] = "cancelled"
		payload["reason_detail"] = "detail"
		payload["by"] = "tester"
		payload["next_base"] = "base"
	case "segment_landed":
		payload["base"] = "base"
		payload["head"] = "head"
		payload["landed_at"] = at
		payload["duration_seconds"] = 1
	case "target_breakage_opened":
		payload["since"] = at
		payload["failing"] = []FailureCheck{}
		payload["last_passed"] = "head"
	case "target_breakage_closed":
		payload["since"] = at
		payload["closed_at"] = at
		payload["fixed_by"] = FixedBy{SegmentID: 1, Head: "head"}
	case "target_paused":
		payload["since"] = at
		payload["reason"] = "paused"
		payload["requested_by"] = "tester"
	case "target_resumed":
		payload["since"] = at
		payload["reason"] = "resumed"
		payload["requested_by"] = "tester"
	case "target_changed_externally":
		payload["previous_head"] = "old"
		payload["new_head"] = "new"
		payload["voided_segments"] = []int64{}
	case "target_missing":
		payload["last_head"] = "head"
		payload["voided_segments"] = []int64{}
	}
	return EventDraft{Type: eventType, At: at, Payload: payload}
}

var allTrainEventTypes = []string{
	"segment_accepted", "segment_retry_requested", "run_started", "run_finished",
	"segment_failed", "segment_passed", "segment_voided", "segment_landed",
	"target_breakage_opened", "target_breakage_closed", "target_paused",
	"target_resumed", "target_changed_externally", "target_missing",
}

func trainEventJSONKeySet(t *testing.T, raw []byte) map[string]bool {
	t.Helper()
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatalf("decoding JSON object %s: %v", raw, err)
	}
	keys := make(map[string]bool, len(object))
	for key := range object {
		keys[key] = true
	}
	return keys
}

func assertTrainEventTrimmedKeySet(t *testing.T, event Event, payload []byte) map[string]bool {
	t.Helper()
	full, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshaling full event %d: %v", event.ID, err)
	}
	fullKeys := trainEventJSONKeySet(t, full)
	want := map[string]bool{"id": true, "type": true, "at": true, "target": true, "schema_version": true}
	for _, field := range []string{
		"segment_id", "kind", "branch", "head", "reason", "next_base",
		"landed_at", "duration_seconds", "accepted_failure", "fixed_by",
	} {
		if fullKeys[field] {
			want[field] = true
		}
	}
	want["details_omitted"] = true
	got := trainEventJSONKeySet(t, payload)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("trimmed payload keys for %s = %v, want exactly %v", event.Type, got, want)
	}
	return got
}

// TestTrainEventTypeDeclarationAndSchemas checks the declared event type, its schemas, schema validation and Guard binding.
func TestTrainEventTypeDeclarationAndSchemas(t *testing.T) {
	var declared *events.Type
	for _, resource := range Module().Resources {
		if typ, ok := resource.(events.Type); ok && typ.Name == "train.event" {
			copied := typ
			declared = &copied
		}
	}
	if declared == nil {
		t.Fatal("Module resources carry no train.event type")
	}
	if !reflect.DeepEqual(*declared, trainEventType) {
		t.Fatalf("declared resource = %+v, want trainEventType", *declared)
	}
	if declared.Title != "Train event" || !reflect.DeepEqual(declared.Servers, []string{"train"}) || declared.Guard != "train.status" {
		t.Errorf("type declaration = %+v, want title Train event, server train, guard train.status", declared)
	}
	for _, phrase := range []string{"train.events", "segment_id", "types", "16 KiB", "details_omitted", "events.id"} {
		if !strings.Contains(declared.Description, phrase) {
			t.Errorf("Description does not mention %q: %s", phrase, declared.Description)
		}
	}
	if strings.Contains(string(declared.Arguments), "x-mcp-header") || strings.Contains(string(declared.Payload), "x-mcp-header") {
		t.Error("Arguments or Payload carries an x-mcp-header annotation")
	}
	guardFound := false
	for _, operation := range trainOperations {
		if operation.Descriptor().ID == declared.Guard {
			guardFound = true
		}
	}
	if !guardFound {
		t.Errorf("Guard %q is not a train operation", declared.Guard)
	}

	var arguments map[string]any
	if err := json.Unmarshal(declared.Arguments, &arguments); err != nil {
		t.Fatalf("decoding Arguments: %v", err)
	}
	if arguments["type"] != "object" || arguments["additionalProperties"] != false {
		t.Errorf("Arguments type/additionalProperties = %v/%v", arguments["type"], arguments["additionalProperties"])
	}
	argProps, ok := arguments["properties"].(map[string]any)
	if !ok || len(argProps) != 3 {
		t.Fatalf("Arguments properties = %v, want target, segment_id and types", arguments["properties"])
	}
	for _, name := range []string{"target", "segment_id", "types"} {
		if _, ok := argProps[name]; !ok {
			t.Errorf("Arguments missing property %q", name)
		}
	}
	if required := arguments["required"].([]any); len(required) != 1 || required[0] != "target" {
		t.Errorf("Arguments required = %v, want [target]", required)
	}

	built, err := manifest.BuildOperation(
		[]core.Resource[speedhttp.Spec]{{Module: ModuleName, Value: trainSpec}},
		declared.Guard,
		manifest.Options{DeclaredEndpoints: []string{trainSpec.Endpoint}},
	)
	if err != nil {
		t.Fatalf("building Guard operation %q: %v", declared.Guard, err)
	}
	if built.Method != http.MethodGet {
		t.Errorf("Guard method = %q, want GET", built.Method)
	}
	if built.SuccessMediaType != "application/json" {
		t.Errorf("Guard success media type = %q, want application/json", built.SuccessMediaType)
	}
	guardSchema, ok := built.Definition.InputSchema.(map[string]any)
	if !ok {
		t.Fatalf("Guard input schema type = %T, want map[string]any", built.Definition.InputSchema)
	}
	var guardRequired []string
	switch required := guardSchema["required"].(type) {
	case []string:
		guardRequired = required
	case []any:
		for _, value := range required {
			name, ok := value.(string)
			if !ok {
				t.Fatalf("Guard required entry %v is %T, want string", value, value)
			}
			guardRequired = append(guardRequired, name)
		}
	}
	sawTarget := false
	for _, name := range guardRequired {
		if name == "target" {
			sawTarget = true
		}
		if _, ok := argProps[name]; !ok {
			t.Errorf("Guard required parameter %q is not an Arguments property", name)
		}
	}
	if !sawTarget {
		t.Errorf("Guard required parameters = %v, want target", guardRequired)
	}
	pathHasTarget := false
	for _, name := range built.PathParams {
		if name == "target" {
			pathHasTarget = true
		}
	}
	if !pathHasTarget {
		t.Errorf("Guard path parameters = %v, want target", built.PathParams)
	}

	var payload map[string]any
	if err := json.Unmarshal(declared.Payload, &payload); err != nil {
		t.Fatalf("decoding Payload: %v", err)
	}
	if payload["type"] != "object" {
		t.Errorf("Payload type = %v, want object", payload["type"])
	}
	payloadProps := payload["properties"].(map[string]any)
	requiredPayload := payload["required"].([]any)
	wantRequired := []string{"id", "type", "at", "target", "schema_version"}
	if len(requiredPayload) != len(wantRequired) {
		t.Errorf("Payload required = %v, want %v", requiredPayload, wantRequired)
	}
	for _, name := range wantRequired {
		found := false
		for _, item := range requiredPayload {
			if item == name {
				found = true
			}
		}
		if !found {
			t.Errorf("Payload required %v missing %q", requiredPayload, name)
		}
	}
	enumValues, ok := payloadProps["type"].(map[string]any)["enum"].([]any)
	if !ok || len(enumValues) != len(allTrainEventTypes) {
		t.Fatalf("Payload type enum = %v, want %d event types", payloadProps["type"], len(allTrainEventTypes))
	}
	gotEnum := make([]string, 0, len(enumValues))
	for _, item := range enumValues {
		gotEnum = append(gotEnum, item.(string))
	}
	wantEnum := append([]string(nil), allTrainEventTypes...)
	sort.Strings(gotEnum)
	sort.Strings(wantEnum)
	if !reflect.DeepEqual(gotEnum, wantEnum) {
		t.Errorf("Payload type enum = %v, want %v", gotEnum, wantEnum)
	}
	details, ok := payloadProps["details_omitted"].(map[string]any)
	if !ok || details["type"] != "boolean" {
		t.Errorf("details_omitted property = %v, want boolean", payloadProps["details_omitted"])
	}

	argSchema := resolveTrainEventSchema(t, declared.Arguments)
	for _, valid := range []map[string]any{
		{"target": "main"},
		{"target": "main", "segment_id": 1, "types": []any{"segment_landed"}},
		{"target": "integ~release-1", "types": []any{"segment_failed", "segment_landed"}},
	} {
		if err := validateTrainEventValue(t, argSchema, valid); err != nil {
			t.Errorf("Arguments rejected valid %v: %v", valid, err)
		}
	}
	for _, invalid := range []map[string]any{
		{},
		{"target": ""},
		{"target": "main", "segment_id": 0},
		{"target": "main", "segment_id": -1},
		{"target": "main", "segment_id": 1.5},
		{"target": "main", "types": []any{}},
		{"target": "main", "types": []any{"segment_landed", "segment_landed"}},
		{"target": "main", "types": []any{"bogus"}},
		{"target": "main", "types": []any{1}},
		{"target": "main", "extra": true},
	} {
		if err := validateTrainEventValue(t, argSchema, invalid); err == nil {
			t.Errorf("Arguments accepted invalid %v, want refusal", invalid)
		}
	}

	payloadSchema := resolveTrainEventSchema(t, declared.Payload)
	full := Event{
		ID: 1, Type: "segment_failed", At: supportTestTime, Target: "main", SchemaVersion: 1,
		SegmentID: 2, RunIDs: []int64{10},
		Failure: &FailureEvidence{
			Checks: []FailureCheck{{
				Check:  "check",
				AppID:  1,
				Source: "check_run",
				Tests:  []string{"TestExample"},
			}},
			DiffFiles:     []string{"internal/train/example.go"},
			DiffFileCount: 1,
			Attempts:      1,
		},
	}
	raw, err := json.Marshal(full)
	if err != nil {
		t.Fatalf("marshaling full event: %v", err)
	}
	if err := validateTrainEventJSON(t, payloadSchema, raw); err != nil {
		t.Errorf("Payload schema rejected full event %s: %v", raw, err)
	}
	trimmed := map[string]any{
		"id": 2, "type": "segment_failed", "at": supportTestTime, "target": "main", "schema_version": 1,
		"segment_id": 2, "details_omitted": true,
	}
	trimmedRaw, _ := json.Marshal(trimmed)
	if err := validateTrainEventJSON(t, payloadSchema, trimmedRaw); err != nil {
		t.Errorf("Payload schema rejected trimmed payload %s: %v", trimmedRaw, err)
	}
}

// TestTrainEventPayloadTrimming checks the 16 KiB boundary, exact trimmed key sets for all event types, and full train.events readback.
func TestTrainEventPayloadTrimming(t *testing.T) {
	small := Event{
		ID: 1, Type: "target_paused", At: supportTestTime, Target: "main", SchemaVersion: 1,
		Since: supportTestTime, Reason: "maintenance", RequestedBy: "operator",
	}
	full, err := trainEventPayload(small)
	if err != nil {
		t.Fatalf("trainEventPayload(small): %v", err)
	}
	wantFull, _ := json.Marshal(small)
	var gotObject, wantObject map[string]any
	if err := json.Unmarshal(full, &gotObject); err != nil {
		t.Fatalf("decoding small payload: %v", err)
	}
	if err := json.Unmarshal(wantFull, &wantObject); err != nil {
		t.Fatalf("decoding full event: %v", err)
	}
	if !reflect.DeepEqual(gotObject, wantObject) {
		t.Errorf("small payload = %v, want full event %v", gotObject, wantObject)
	}
	if _, ok := gotObject["details_omitted"]; ok {
		t.Error("small payload carries details_omitted")
	}

	exact := trainEventWithDetailSize(t, eventPayloadMaxBytes)
	raw, err := trainEventPayload(exact)
	if err != nil {
		t.Fatalf("trainEventPayload(exact): %v", err)
	}
	if len(raw) != eventPayloadMaxBytes {
		t.Fatalf("exact boundary payload length = %d, want %d", len(raw), eventPayloadMaxBytes)
	}
	var exactObject map[string]any
	if err := json.Unmarshal(raw, &exactObject); err != nil {
		t.Fatalf("decoding exact boundary payload: %v", err)
	}
	if _, ok := exactObject["details_omitted"]; ok {
		t.Error("payload exactly at 16384 bytes was trimmed")
	}

	over := trainEventWithDetailSize(t, eventPayloadMaxBytes+1)
	trimmed, err := trainEventPayload(over)
	if err != nil {
		t.Fatalf("trainEventPayload(over): %v", err)
	}
	if len(trimmed) >= eventPayloadMaxBytes {
		t.Errorf("trimmed payload length = %d, want under %d", len(trimmed), eventPayloadMaxBytes)
	}
	var trimmedObject map[string]any
	if err := json.Unmarshal(trimmed, &trimmedObject); err != nil {
		t.Fatalf("decoding trimmed payload: %v", err)
	}
	if trimmedObject["details_omitted"] != true {
		t.Errorf("trimmed payload details_omitted = %v, want true", trimmedObject["details_omitted"])
	}
	if _, ok := trimmedObject["reason_detail"]; ok {
		t.Error("trimmed payload kept reason_detail")
	}
	if _, ok := trimmedObject["by"]; ok {
		t.Error("trimmed payload kept by")
	}
	if _, ok := trimmedObject["next_base"]; !ok {
		t.Error("trimmed payload dropped next_base")
	}
	trimmedKeys := assertTrainEventTrimmedKeySet(t, over, trimmed)
	for _, field := range []string{"id", "type", "at", "target", "schema_version", "segment_id", "branch", "head", "next_base"} {
		if !trimmedKeys[field] {
			t.Errorf("trimmed payload omitted bounded field %q", field)
		}
	}

	env := newReadOnlyTestEnv(t)
	largeDraft := EventDraft{
		Type: "segment_failed",
		At:   supportTestTime,
		Payload: map[string]any{
			"segment_id": 7,
			"run_ids":    []int64{101, 102},
			"failure": FailureEvidence{
				Checks: []FailureCheck{{
					Check:  "check",
					AppID:  1,
					Source: "check_run",
					Tests:  []string{strings.Repeat("T", 8000)},
				}},
				DiffFiles:     []string{strings.Repeat("f", 20000)},
				DiffFileCount: 2,
				Attempts:      3,
			},
			"failed_tests": []string{strings.Repeat("test", 7000)},
			"failed_jobs":  []string{"check"},
		},
	}
	event := seedTrainEvents(t, env, "main", largeDraft)[0]
	fullRaw, _ := json.Marshal(event)
	if len(fullRaw) <= eventPayloadMaxBytes {
		t.Fatalf("large event marshaled to %d bytes, want over %d", len(fullRaw), eventPayloadMaxBytes)
	}
	largePayload, err := trainEventPayload(event)
	if err != nil {
		t.Fatalf("trainEventPayload(large): %v", err)
	}
	var largeObject map[string]any
	if err := json.Unmarshal(largePayload, &largeObject); err != nil {
		t.Fatalf("decoding large trimmed payload: %v", err)
	}
	if largeObject["details_omitted"] != true {
		t.Errorf("large trimmed details_omitted = %v, want true", largeObject["details_omitted"])
	}
	for _, dropped := range []string{"failure", "failed_tests", "failed_jobs", "run_ids"} {
		if _, ok := largeObject[dropped]; ok {
			t.Errorf("large trimmed payload kept %q", dropped)
		}
	}
	allowed := map[string]bool{
		"id": true, "type": true, "at": true, "target": true, "schema_version": true,
		"segment_id": true, "kind": true, "branch": true, "head": true, "reason": true,
		"next_base": true, "landed_at": true, "duration_seconds": true,
		"accepted_failure": true, "fixed_by": true, "details_omitted": true,
	}
	for key := range largeObject {
		if !allowed[key] {
			t.Errorf("large trimmed payload carries unexpected field %q", key)
		}
	}
	payloadSchema := resolveTrainEventSchema(t, trainEventType.Payload)
	if err := validateTrainEventJSON(t, payloadSchema, largePayload); err != nil {
		t.Errorf("Payload schema rejected large trimmed payload: %v", err)
	}

	resp, perr := env.svc.Events(context.Background(), EventsRequest{
		Target: "main",
		Since:  strconv.FormatInt(event.ID-1, 10),
		Until:  strconv.FormatInt(event.ID, 10),
		Limit:  "10",
	})
	if perr != nil {
		t.Fatalf("reading full failed event through train.events: %v", perr)
	}
	if len(resp.Events) != 1 || resp.Events[0].Failure == nil {
		t.Fatalf("train.events returned %+v, want full failure evidence", resp.Events)
	}
	if resp.Events[0].Failure.DiffFileCount != 2 || len(resp.Events[0].Failure.DiffFiles) != 1 ||
		len(resp.Events[0].Failure.DiffFiles[0]) != 20000 {
		t.Errorf("full failure evidence = %+v, want untrimmed diff files", resp.Events[0].Failure)
	}
	if len(resp.Events[0].FailedTests) != 1 || len(resp.Events[0].FailedTests[0]) != 28000 {
		t.Errorf("full failed_tests was trimmed: %+v", resp.Events[0].FailedTests)
	}

	accepted := Event{
		ID: 8, Type: "segment_accepted", At: supportTestTime, Target: "main", SchemaVersion: 1,
		SegmentID: 3, Kind: "urgent", Branch: "train/main/test", Base: "base-drop", Head: "head",
		Tag: strings.Repeat("t", 20000), RequestedBy: "requested-drop", Reason: "kept-reason",
	}
	acceptedRaw, err := trainEventPayload(accepted)
	if err != nil {
		t.Fatalf("trainEventPayload(accepted): %v", err)
	}
	var acceptedObject map[string]any
	if err := json.Unmarshal(acceptedRaw, &acceptedObject); err != nil {
		t.Fatalf("decoding accepted payload: %v", err)
	}
	if len(acceptedRaw) >= eventPayloadMaxBytes || acceptedObject["details_omitted"] != true {
		t.Errorf("accepted payload was not trimmed: len=%d object=%v", len(acceptedRaw), acceptedObject)
	}
	assertTrainEventTrimmedKeySet(t, accepted, acceptedRaw)
	for _, kept := range []string{"segment_id", "kind", "branch", "head", "reason"} {
		if _, ok := acceptedObject[kept]; !ok {
			t.Errorf("accepted trimmed payload missing %q", kept)
		}
	}
	for _, dropped := range []string{"tag", "base", "requested_by", "voided_segments"} {
		if _, ok := acceptedObject[dropped]; ok {
			t.Errorf("accepted trimmed payload kept %q", dropped)
		}
	}
	if err := validateTrainEventJSON(t, payloadSchema, acceptedRaw); err != nil {
		t.Errorf("Payload schema rejected accepted trimmed payload: %v", err)
	}

	closed := Event{
		ID: 9, Type: "target_breakage_closed", At: supportTestTime, Target: "main", SchemaVersion: 1,
		Since: supportTestTime, ClosedAt: supportTestTime, FixedBy: &FixedBy{SegmentID: 4, Head: "fix-head"},
		Tag: strings.Repeat("z", 20000), RequestedBy: "drop-requester", Reason: "kept-reason",
	}
	closedRaw, err := trainEventPayload(closed)
	if err != nil {
		t.Fatalf("trainEventPayload(closed): %v", err)
	}
	var closedObject map[string]any
	if err := json.Unmarshal(closedRaw, &closedObject); err != nil {
		t.Fatalf("decoding closed payload: %v", err)
	}
	if len(closedRaw) >= eventPayloadMaxBytes || closedObject["details_omitted"] != true {
		t.Errorf("closed payload was not trimmed: len=%d object=%v", len(closedRaw), closedObject)
	}
	assertTrainEventTrimmedKeySet(t, closed, closedRaw)
	if _, ok := closedObject["fixed_by"]; !ok {
		t.Error("closed trimmed payload dropped fixed_by")
	}
	for _, dropped := range []string{"tag", "since", "closed_at", "requested_by"} {
		if _, ok := closedObject[dropped]; ok {
			t.Errorf("closed trimmed payload kept %q", dropped)
		}
	}
	if err := validateTrainEventJSON(t, payloadSchema, closedRaw); err != nil {
		t.Errorf("Payload schema rejected closed trimmed payload: %v", err)
	}

	for index, eventType := range allTrainEventTypes {
		var segmentID int64
		if index%2 == 1 {
			segmentID = 2
		}
		draft := draftForEventType(eventType, supportTestTime.Add(time.Duration(index)*time.Minute), segmentID)
		encodedPayload, err := json.Marshal(draft.Payload)
		if err != nil {
			t.Fatalf("marshaling draft payload for %s: %v", eventType, err)
		}
		row := eventRow{
			ID: int64(index + 1), Repo: "repo", Target: "main",
			At: supportTestTime, Type: eventType, Payload: string(encodedPayload),
		}
		event, _, err := eventFromRow(row)
		if err != nil {
			t.Fatalf("building event %s: %v", eventType, err)
		}
		event.Tag = strings.Repeat("t", 20000)
		full, err := json.Marshal(event)
		if err != nil {
			t.Fatalf("marshaling oversized %s event: %v", eventType, err)
		}
		if len(full) <= eventPayloadMaxBytes {
			t.Fatalf("oversized %s event marshaled to %d bytes, want over %d", eventType, len(full), eventPayloadMaxBytes)
		}
		trimmed, err := trainEventPayload(event)
		if err != nil {
			t.Fatalf("trimming %s event: %v", eventType, err)
		}
		if len(trimmed) >= eventPayloadMaxBytes {
			t.Errorf("trimmed %s payload length = %d, want under %d", eventType, len(trimmed), eventPayloadMaxBytes)
		}
		keys := assertTrainEventTrimmedKeySet(t, event, trimmed)
		if err := validateTrainEventJSON(t, payloadSchema, trimmed); err != nil {
			t.Errorf("Payload schema rejected trimmed %s payload: %v", eventType, err)
		}
		switch eventType {
		case "segment_passed":
			if !keys["accepted_failure"] {
				t.Error("trimmed segment_passed payload dropped accepted_failure")
			}
		case "segment_landed":
			for _, field := range []string{"landed_at", "duration_seconds"} {
				if !keys[field] {
					t.Errorf("trimmed segment_landed payload dropped %s", field)
				}
			}
		case "target_breakage_closed":
			if !keys["fixed_by"] {
				t.Error("trimmed target_breakage_closed payload dropped fixed_by")
			}
		case "segment_voided":
			if !keys["next_base"] || keys["by"] {
				t.Errorf("trimmed segment_voided keys = %v, want next_base kept and by dropped", keys)
			}
		case "segment_failed":
			for _, dropped := range []string{"failure", "run_ids", "tag"} {
				if keys[dropped] {
					t.Errorf("trimmed segment_failed payload kept %s", dropped)
				}
			}
		case "target_changed_externally", "target_missing":
			if keys["voided_segments"] || keys["tag"] {
				t.Errorf("trimmed %s keys = %v, want voided_segments and tag dropped", eventType, keys)
			}
		}
	}
}

func trainEventWithDetailSize(t *testing.T, size int) Event {
	t.Helper()
	event := Event{
		ID: 6, Type: "segment_voided", At: supportTestTime, Target: "main", SchemaVersion: 1,
		SegmentID: 2, Branch: "train/main/test", Head: "head", Reason: "cancelled", By: "tester", NextBase: "base",
	}
	base, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshaling base event: %v", err)
	}
	pad := size - len(base)
	if pad < 0 {
		t.Fatalf("requested event size %d is below base size %d", size, len(base))
	}
	event.ReasonDetail = strings.Repeat("x", pad)
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshaling sized event: %v", err)
	}
	if len(raw) != size {
		t.Fatalf("sized event marshaled to %d bytes, want %d", len(raw), size)
	}
	return event
}

// TestTrainEventOpenArgumentValidation checks Open rejects malformed or disallowed arguments with ErrInvalidArguments and never calls GitHub.
func TestTrainEventOpenArgumentValidation(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	source := &trainEventSource{svc: env.svc}
	beforeCalls := env.gh.totalBranchHeadCalls()
	invalid := []string{
		`null`, `[]`, `{`, `{}`, `{"target":null}`, `{"target":123}`,
		`{"target":""}`, `{"target":"."}`, `{"target":".."}`, `{"target":"main/x"}`,
		`{"target":"other"}`, `{"target":"main","extra":true}`,
		`{"target":"main","segment_id":0}`, `{"target":"main","segment_id":-1}`,
		`{"target":"main","segment_id":1.5}`, `{"target":"main","segment_id":null}`,
		`{"target":"main","segment_id":"1"}`,
		`{"target":"main","types":[]}`, `{"target":"main","types":null}`,
		`{"target":"main","types":["segment_landed","segment_landed"]}`,
		`{"target":"main","types":["bogus"]}`, `{"target":"main","types":[1]}`,
		`{"target":"main","types":"segment_landed"}`,
	}
	for _, arguments := range invalid {
		stream, err := source.Open(context.Background(), events.Caller{}, json.RawMessage(arguments))
		if err == nil || !errors.Is(err, events.ErrInvalidArguments) {
			if stream != nil {
				stream.Close()
			}
			t.Errorf("Open(%s) = (%v, %v), want ErrInvalidArguments", arguments, stream, err)
		}
	}
	for _, valid := range []string{
		`{"target":"main"}`,
		`{"target":"main","segment_id":1,"types":["segment_landed"]}`,
		`{"target":"main","types":["segment_accepted","segment_failed","segment_landed","segment_voided"]}`,
	} {
		stream, err := source.Open(context.Background(), events.Caller{}, json.RawMessage(valid))
		if err != nil {
			t.Errorf("Open(%s): %v", valid, err)
			continue
		}
		stream.Close()
	}
	if got := env.gh.totalBranchHeadCalls(); got != beforeCalls {
		t.Errorf("Open changed GitHub branch head calls from %d to %d", beforeCalls, got)
	}
}

// TestTrainEventOpenTargetDecodingAndEnded checks target path decoding, allowed-target checks and Open's ErrEnded mapping without GitHub calls.
func TestTrainEventOpenTargetDecodingAndEnded(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	ctx := context.Background()
	env.gh.setBranch("integ/release-1", "head-integ")
	if _, perr := env.svc.actorFor(ctx, "integ/release-1", targetAutoRegister); perr != nil {
		t.Fatalf("registering integ/release-1: %v", perr)
	}
	seeded := seedTrainEvents(t, env, "integ/release-1", pausedDraft(supportTestTime, "paused"))[0]
	beforeCalls := env.gh.totalBranchHeadCalls()

	stream := openTrainEventStream(t, env, `{"target":"integ~release-1"}`)
	if got := env.gh.totalBranchHeadCalls(); got != beforeCalls {
		t.Errorf("Open encoded target changed GitHub calls from %d to %d", beforeCalls, got)
	}
	if stream.target != "integ/release-1" {
		t.Errorf("decoded target = %q, want integ/release-1", stream.target)
	}
	latest, err := stream.Latest(ctx)
	if err != nil || latest != strconv.FormatInt(seeded.ID, 10) {
		t.Errorf("Latest = (%q, %v), want %d", latest, err, seeded.ID)
	}
	page, err := stream.Read(ctx, "0", time.Time{})
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("Read = (%+v, %v), want one event", page, err)
	}
	payload, _ := page.Events[0].Payload.(json.RawMessage)
	if !strings.Contains(string(payload), `"target":"integ/release-1"`) {
		t.Errorf("event payload = %s, want target integ/release-1", payload)
	}

	source := &trainEventSource{svc: env.svc}
	if _, err := source.Open(ctx, events.Caller{}, json.RawMessage(`{"target":"integ/release-1"}`)); !errors.Is(err, events.ErrInvalidArguments) {
		t.Errorf("raw slash target error = %v, want ErrInvalidArguments", err)
	}
	if _, err := source.Open(ctx, events.Caller{}, json.RawMessage(`{"target":"other"}`)); !errors.Is(err, events.ErrInvalidArguments) {
		t.Errorf("disallowed target error = %v, want ErrInvalidArguments", err)
	}
	if _, err := source.Open(ctx, events.Caller{}, json.RawMessage(`{"target":"integ~missing"}`)); !errors.Is(err, events.ErrEnded) {
		t.Errorf("unregistered target error = %v, want ErrEnded", err)
	}
	if got := env.gh.totalBranchHeadCalls(); got != beforeCalls {
		t.Errorf("failed Open calls changed GitHub calls from %d to %d", beforeCalls, got)
	}

	if err := env.db.Table("targets").Where("repo = ? AND target = ?", env.repo, "main").Update("invalid_at", supportTestTime).Error; err != nil {
		t.Fatalf("marking main invalid: %v", err)
	}
	if _, err := source.Open(ctx, events.Caller{}, json.RawMessage(`{"target":"main"}`)); !errors.Is(err, events.ErrEnded) {
		t.Errorf("invalid target error = %v, want ErrEnded", err)
	}
	if got := env.gh.totalBranchHeadCalls(); got != beforeCalls {
		t.Errorf("Open invalid target changed GitHub calls from %d to %d", beforeCalls, got)
	}
}

// TestTrainEventFilters checks type, segment and combined filters advance the cursor past filtered events.
func TestTrainEventFilters(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	drafts := make([]EventDraft, 0, len(allTrainEventTypes))
	segmentTypes := map[string]int64{
		"segment_accepted": 1, "segment_retry_requested": 1, "run_started": 1, "run_finished": 1,
		"segment_failed": 2, "segment_passed": 2, "segment_voided": 2, "segment_landed": 2,
	}
	for i, eventType := range allTrainEventTypes {
		drafts = append(drafts, draftForEventType(eventType, supportTestTime.Add(time.Duration(i)*time.Minute), segmentTypes[eventType]))
	}
	seeded := seedTrainEvents(t, env, "main", drafts...)
	if len(seeded) != 14 {
		t.Fatalf("seeded %d events, want 14", len(seeded))
	}
	lastID := strconv.FormatInt(seeded[len(seeded)-1].ID, 10)
	ctx := context.Background()

	all := openTrainEventStream(t, env, `{"target":"main"}`)
	page, err := all.Read(ctx, "0", time.Time{})
	if err != nil {
		t.Fatalf("Read all: %v", err)
	}
	if len(page.Events) != 14 || page.More || page.Truncated || page.Cursor != lastID {
		t.Fatalf("Read all = %d events cursor=%q more=%v truncated=%v, want 14 cursor %s", len(page.Events), page.Cursor, page.More, page.Truncated, lastID)
	}
	gotTypes := map[string]bool{}
	for _, event := range page.Events {
		var obj map[string]any
		raw, ok := event.Payload.(json.RawMessage)
		if !ok {
			t.Fatalf("payload type = %T", event.Payload)
		}
		if err := json.Unmarshal(raw, &obj); err != nil {
			t.Fatalf("decoding event payload: %v", err)
		}
		gotTypes[obj["type"].(string)] = true
		if event.ID != event.Cursor {
			t.Errorf("event ID %q != cursor %q", event.ID, event.Cursor)
		}
	}
	for _, eventType := range allTrainEventTypes {
		if !gotTypes[eventType] {
			t.Errorf("unfiltered subscription did not deliver %q", eventType)
		}
	}

	byType := openTrainEventStream(t, env, `{"target":"main","types":["segment_landed"]}`)
	page, err = byType.Read(ctx, "0", time.Time{})
	if err != nil {
		t.Fatalf("Read by type: %v", err)
	}
	if len(page.Events) != 1 || page.Cursor != lastID || page.More {
		t.Fatalf("Read by type = %d events cursor=%q more=%v, want 1 cursor %s", len(page.Events), page.Cursor, page.More, lastID)
	}
	if page.Events[0].ID != strconv.FormatInt(seeded[7].ID, 10) {
		t.Errorf("segment_landed event ID = %s, want %d", page.Events[0].ID, seeded[7].ID)
	}

	bySegment := openTrainEventStream(t, env, `{"target":"main","segment_id":1}`)
	page, err = bySegment.Read(ctx, "0", time.Time{})
	if err != nil {
		t.Fatalf("Read by segment: %v", err)
	}
	segmentOne := map[string]bool{}
	for _, event := range page.Events {
		raw := event.Payload.(json.RawMessage)
		var obj map[string]any
		_ = json.Unmarshal(raw, &obj)
		segmentOne[obj["type"].(string)] = true
	}
	for _, want := range []string{"segment_accepted", "segment_retry_requested", "run_started", "run_finished"} {
		if !segmentOne[want] {
			t.Errorf("segment_id=1 subscription missing %q", want)
		}
	}
	if len(segmentOne) != 4 {
		t.Errorf("segment_id=1 delivered %v, want four segment events", segmentOne)
	}
	if page.Cursor != lastID {
		t.Errorf("segment_id=1 cursor = %q, want last raw id %s", page.Cursor, lastID)
	}

	combined := openTrainEventStream(t, env, `{"target":"main","segment_id":2,"types":["segment_landed"]}`)
	page, err = combined.Read(ctx, "0", time.Time{})
	if err != nil {
		t.Fatalf("Read combined filter: %v", err)
	}
	if len(page.Events) != 1 || page.Events[0].ID != strconv.FormatInt(seeded[7].ID, 10) {
		t.Errorf("combined filter events = %+v, want landed event %d", page.Events, seeded[7].ID)
	}

	filteredOut := openTrainEventStream(t, env, `{"target":"main","segment_id":99,"types":["segment_landed"]}`)
	page, err = filteredOut.Read(ctx, "0", time.Time{})
	if err != nil {
		t.Fatalf("Read filtered out: %v", err)
	}
	if len(page.Events) != 0 || page.Cursor != lastID || page.More || page.Truncated {
		t.Errorf("filtered out page = %+v, want empty cursor %s no more", page, lastID)
	}
}

// TestTrainEventCursorsAndTruncation checks canonical cursor parsing, known ranges and truncation cursor selection.
func TestTrainEventCursorsAndTruncation(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	drafts := make([]EventDraft, 5)
	for i := range drafts {
		drafts[i] = pausedDraft(supportTestTime.Add(time.Duration(i)*time.Minute), fmt.Sprintf("paused-%d", i))
	}
	seeded := seedTrainEvents(t, env, "main", drafts...)
	ids := make([]int64, len(seeded))
	for i, event := range seeded {
		ids[i] = event.ID
	}
	ctx := context.Background()

	stream := openTrainEventStream(t, env, `{"target":"main"}`)
	page, err := stream.Read(ctx, "0", time.Time{})
	if err != nil || len(page.Events) != 5 || page.Cursor != strconv.FormatInt(ids[4], 10) || page.Truncated || page.More {
		t.Fatalf("Read(0) = %+v, %v; want 5 events cursor %d", page, err, ids[4])
	}
	for _, after := range []string{"01", "abc", "+1", "00", " 1"} {
		page, err = stream.Read(ctx, after, time.Time{})
		if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != "0" {
			t.Errorf("Read(%q) with C=0 = %+v, %v; want truncated cursor 0", after, page, err)
		}
	}
	mid := strconv.FormatInt(ids[1], 10)
	page, err = stream.Read(ctx, mid, time.Time{})
	if err != nil || len(page.Events) != 3 || page.Cursor != strconv.FormatInt(ids[4], 10) || page.Truncated {
		t.Fatalf("Read(mid) = %+v, %v; want 3 events cursor %d", page, err, ids[4])
	}
	if page.Events[0].ID != strconv.FormatInt(ids[2], 10) {
		t.Errorf("Read(mid) first event = %s, want %d", page.Events[0].ID, ids[2])
	}

	supportDeleteEventsThrough(t, env.db, env.svc.store, env.repo, "main", ids[1])
	oldest := strconv.FormatInt(ids[1], 10)
	for _, after := range []string{"0" + oldest, "000" + oldest} {
		page, err = stream.Read(ctx, after, time.Time{})
		if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != oldest {
			t.Errorf("Read(noncanonical value equal to C %q) = %+v, %v; want truncated cursor %s", after, page, err, oldest)
		}
	}
	page, err = stream.Read(ctx, oldest, time.Time{})
	if err != nil || len(page.Events) != 3 || page.Cursor != strconv.FormatInt(ids[4], 10) || page.Truncated {
		t.Fatalf("Read(oldest cursor) = %+v, %v; want events after oldest", page, err)
	}
	for _, after := range []string{"0", strconv.FormatInt(ids[0], 10)} {
		page, err = stream.Read(ctx, after, time.Time{})
		if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != oldest {
			t.Errorf("Read(%q) after cleanup = %+v, %v; want truncated cursor %s", after, page, err, oldest)
		}
	}
	page, err = stream.Read(ctx, strconv.FormatInt(ids[4]+1, 10), time.Time{})
	if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != oldest {
		t.Errorf("Read(ahead) = %+v, %v; want truncated cursor %s", page, err, oldest)
	}
	for _, after := range []string{"", "01", "00", "+1", "-1", " 1", "1.0", "abc", "99999999999999999999999999"} {
		page, err = stream.Read(ctx, after, time.Time{})
		if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != oldest || page.Cursor == after {
			t.Errorf("Read(invalid cursor %q) = %+v, %v; want truncated cursor %s", after, page, err, oldest)
		}
	}
}

// TestTrainEventNotBefore checks the notBefore floor and truncation cursor across zero, middle and late times.
func TestTrainEventNotBefore(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	base := supportTestTime
	drafts := []EventDraft{
		pausedDraft(base, "e1"),
		pausedDraft(base.Add(time.Minute), "e2"),
		pausedDraft(base.Add(2*time.Minute), "e3"),
		pausedDraft(base.Add(3*time.Minute), "e4"),
	}
	seeded := seedTrainEvents(t, env, "main", drafts...)
	ids := make([]int64, len(seeded))
	for i, event := range seeded {
		ids[i] = event.ID
	}
	ctx := context.Background()
	stream := openTrainEventStream(t, env, `{"target":"main"}`)

	all, err := stream.Read(ctx, "0", time.Time{})
	if err != nil || len(all.Events) != 4 || all.Truncated {
		t.Fatalf("Read zero notBefore = %+v, %v", all, err)
	}
	beforeFirst, err := stream.Read(ctx, "0", base.Add(-time.Minute))
	if err != nil || len(beforeFirst.Events) != 4 || beforeFirst.Truncated {
		t.Fatalf("Read before first event = %+v, %v", beforeFirst, err)
	}

	middle := base.Add(2 * time.Minute)
	secondID := strconv.FormatInt(ids[1], 10)
	page, err := stream.Read(ctx, "0", middle)
	if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != secondID {
		t.Fatalf("Read(0, middle) = %+v, %v; want truncated cursor %s", page, err, secondID)
	}
	page, err = stream.Read(ctx, secondID, middle)
	if err != nil || page.Truncated || len(page.Events) != 2 {
		t.Fatalf("Read(floor, middle) = %+v, %v; want e3 and e4", page, err)
	}
	if page.Events[0].ID != strconv.FormatInt(ids[2], 10) || page.Events[1].ID != strconv.FormatInt(ids[3], 10) {
		t.Errorf("Read(floor, middle) events = %v, want %d and %d", page.Events, ids[2], ids[3])
	}
	page, err = stream.Read(ctx, strconv.FormatInt(ids[3], 10), middle)
	if err != nil || page.Truncated || len(page.Events) != 0 || page.Cursor != strconv.FormatInt(ids[3], 10) {
		t.Errorf("Read(after floor, middle) = %+v, %v; want empty", page, err)
	}
	page, err = stream.Read(ctx, secondID, base.Add(10*time.Minute))
	if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != strconv.FormatInt(ids[3], 10) {
		t.Errorf("Read(floor, after all) = %+v, %v; want truncated cursor %d", page, err, ids[3])
	}
	page, err = stream.Read(ctx, strconv.FormatInt(ids[3], 10), base.Add(10*time.Minute))
	if err != nil || page.Truncated || len(page.Events) != 0 {
		t.Errorf("Read(last, after all) = %+v, %v; want empty not truncated", page, err)
	}
	for _, after := range []string{"bogus", strconv.FormatInt(ids[3]+1, 10)} {
		page, err = stream.Read(ctx, after, middle)
		if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != secondID {
			t.Errorf("Read(%q, middle) = %+v, %v; want truncated cursor %s", after, page, err, secondID)
		}
	}
}

// TestTrainEventPagination checks the 200 raw-event scan limit and More behavior for exact, split and filtered pages.
func TestTrainEventPagination(t *testing.T) {
	base := supportTestTime
	ctx := context.Background()
	seed := func(env *readOnlyTestEnv, count int) []Event {
		drafts := make([]EventDraft, count)
		for i := range drafts {
			drafts[i] = pausedDraft(base.Add(time.Duration(i)*time.Second), fmt.Sprintf("event-%d", i))
		}
		return seedTrainEvents(t, env, "main", drafts...)
	}

	env := newReadOnlyTestEnv(t)
	t.Run("exactly 200", func(t *testing.T) {
		exactEnv := newReadOnlyTestEnv(t)
		seeded := seed(exactEnv, 200)
		stream := openTrainEventStream(t, exactEnv, `{"target":"main"}`)
		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 200 || page.More || page.Cursor != strconv.FormatInt(seeded[199].ID, 10) {
			t.Fatalf("Read 200 = %d events cursor=%q more=%v err=%v", len(page.Events), page.Cursor, page.More, err)
		}
	})

	seeded := seed(env, 200)
	stream := openTrainEventStream(t, env, `{"target":"main"}`)
	page, err := stream.Read(ctx, "0", time.Time{})
	if err != nil || len(page.Events) != 200 || page.More || page.Cursor != strconv.FormatInt(seeded[199].ID, 10) {
		t.Fatalf("Read exactly 200 = %+v, %v", page, err)
	}
	extra := seedTrainEvents(t, env, "main", pausedDraft(base.Add(201*time.Second), "event-200"))[0]
	page, err = stream.Read(ctx, "0", time.Time{})
	if err != nil || len(page.Events) != 200 || !page.More || page.Cursor != strconv.FormatInt(seeded[199].ID, 10) {
		t.Fatalf("Read 201 first page = %+v, %v", page, err)
	}
	page, err = stream.Read(ctx, page.Cursor, time.Time{})
	if err != nil || len(page.Events) != 1 || page.More || page.Events[0].ID != strconv.FormatInt(extra.ID, 10) {
		t.Fatalf("Read 201 second page = %+v, %v", page, err)
	}

	envFiltered := newReadOnlyTestEnv(t)
	filteredSeeded := seed(envFiltered, 201)
	filtered := openTrainEventStream(t, envFiltered, `{"target":"main","types":["target_missing"]}`)
	page, err = filtered.Read(ctx, "0", time.Time{})
	if err != nil || len(page.Events) != 0 || !page.More || page.Cursor != strconv.FormatInt(filteredSeeded[199].ID, 10) {
		t.Fatalf("Read 201 filtered first page = %+v, %v", page, err)
	}
	page, err = filtered.Read(ctx, page.Cursor, time.Time{})
	if err != nil || len(page.Events) != 0 || page.More || page.Cursor != strconv.FormatInt(filteredSeeded[200].ID, 10) {
		t.Fatalf("Read 201 filtered second page = %+v, %v", page, err)
	}
}

// TestTrainEventPageBudget checks the exact 512 KiB page boundary and complete reassembly from continuation cursors.
func TestTrainEventPageBudget(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	base := supportTestTime
	drafts := make([]EventDraft, 40)
	for i := range drafts {
		drafts[i] = pausedDraft(base.Add(time.Duration(i)*time.Second), strings.Repeat("x", 14000))
	}
	seeded := seedTrainEvents(t, env, "main", drafts...)
	stream := openTrainEventStream(t, env, `{"target":"main"}`)
	ctx := context.Background()

	const wantBudget = 512 * 1024
	expectedUsed := 0
	expectedCount := 0
	for _, event := range seeded {
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatalf("marshaling seeded event %d: %v", event.ID, err)
		}
		if len(raw) > eventPayloadMaxBytes {
			t.Fatalf("fixture event %d marshaled to %d bytes, above trim limit", event.ID, len(raw))
		}
		cost := len(raw)
		if expectedCount > 0 {
			cost++
		}
		if expectedCount > 0 && expectedUsed+cost > wantBudget {
			break
		}
		expectedUsed += cost
		expectedCount++
	}
	if expectedCount == 0 || expectedCount >= len(seeded) || expectedCount >= trainEventPageScanLimit {
		t.Fatalf("fixture expected first page count = %d of %d, want budget-bound below scan limit", expectedCount, len(seeded))
	}
	expectedCursor := strconv.FormatInt(seeded[expectedCount-1].ID, 10)
	first, err := stream.Read(ctx, "0", time.Time{})
	if err != nil {
		t.Fatalf("first Read: %v", err)
	}
	if len(first.Events) != expectedCount || !first.More || first.Cursor != expectedCursor {
		t.Fatalf("first page = %d events cursor=%q more=%v, want %d events cursor %q more=true",
			len(first.Events), first.Cursor, first.More, expectedCount, expectedCursor)
	}
	firstUsed := 0
	for i, event := range first.Events {
		raw, ok := event.Payload.(json.RawMessage)
		if !ok {
			t.Fatalf("payload type = %T", event.Payload)
		}
		if i > 0 {
			firstUsed++
		}
		firstUsed += len(raw)
	}
	if firstUsed != expectedUsed || firstUsed > wantBudget {
		t.Errorf("first page payload bytes = %d, want %d at most %d", firstUsed, expectedUsed, wantBudget)
	}
	nextRaw, _ := json.Marshal(seeded[expectedCount])
	if firstUsed+1+len(nextRaw) <= wantBudget {
		t.Errorf("adding next event (%d bytes) would keep the page within %d bytes; budget boundary not reached",
			len(nextRaw), wantBudget)
	}

	var collected []string
	after := "0"
	pages := 0
	for {
		page, err := stream.Read(ctx, after, time.Time{})
		if err != nil {
			t.Fatalf("Read after %s: %v", after, err)
		}
		if page.Truncated {
			t.Fatalf("unexpected truncation at %s", after)
		}
		used := 0
		for i, event := range page.Events {
			raw, ok := event.Payload.(json.RawMessage)
			if !ok {
				t.Fatalf("payload type = %T", event.Payload)
			}
			if i > 0 {
				used++
			}
			used += len(raw)
			collected = append(collected, event.ID)
		}
		if used > wantBudget {
			t.Errorf("page %d payloads used %d bytes, want at most %d", pages, used, wantBudget)
		}
		pages++
		if page.Cursor == after {
			t.Fatalf("page %d cursor did not advance past %s", pages, after)
		}
		after = page.Cursor
		if !page.More {
			break
		}
		if pages > len(seeded) {
			t.Fatal("pagination did not terminate")
		}
	}
	if pages < 2 {
		t.Fatalf("pages = %d, want at least 2", pages)
	}
	if len(collected) != len(seeded) {
		t.Fatalf("collected %d events, want %d", len(collected), len(seeded))
	}
	want := make([]string, len(seeded))
	sort.Strings(collected)
	for i, event := range seeded {
		want[i] = strconv.FormatInt(event.ID, 10)
	}
	sort.Strings(want)
	if !reflect.DeepEqual(collected, want) {
		t.Errorf("collected ids = %v, want %v", collected, want)
	}
}

// TestTrainEventReadsIsolateTargets checks events, Latest, cursor ranges and notBefore floors stay within one target.
func TestTrainEventReadsIsolateTargets(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	ctx := context.Background()
	env.gh.setBranch("integ/release-1", "head-integ")
	if _, perr := env.svc.actorFor(ctx, "integ/release-1", targetAutoRegister); perr != nil {
		t.Fatalf("registering integ/release-1: %v", perr)
	}
	base := supportTestTime
	mainFirst := seedTrainEvents(t, env, "main", pausedDraft(base, "m1"))[0]
	integFirst := seedTrainEvents(t, env, "integ/release-1", pausedDraft(base.Add(time.Minute), "i1"))[0]
	mainSecond := seedTrainEvents(t, env, "main", pausedDraft(base.Add(2*time.Minute), "m2"))[0]
	integSecond := seedTrainEvents(t, env, "integ/release-1", pausedDraft(base.Add(3*time.Minute), "i2"))[0]

	mainStream := openTrainEventStream(t, env, `{"target":"main"}`)
	integStream := openTrainEventStream(t, env, `{"target":"integ~release-1"}`)
	latestMain, err := mainStream.Latest(ctx)
	if err != nil || latestMain != strconv.FormatInt(mainSecond.ID, 10) {
		t.Errorf("main Latest = (%q, %v), want %d", latestMain, err, mainSecond.ID)
	}
	latestInteg, err := integStream.Latest(ctx)
	if err != nil || latestInteg != strconv.FormatInt(integSecond.ID, 10) {
		t.Errorf("integ Latest = (%q, %v), want %d", latestInteg, err, integSecond.ID)
	}

	eventIDs := func(t *testing.T, page events.Page) []int64 {
		t.Helper()
		ids := make([]int64, 0, len(page.Events))
		for _, event := range page.Events {
			id, err := strconv.ParseInt(event.ID, 10, 64)
			if err != nil {
				t.Fatalf("event ID %q: %v", event.ID, err)
			}
			ids = append(ids, id)
		}
		return ids
	}
	mainPage, err := mainStream.Read(ctx, "0", time.Time{})
	if err != nil {
		t.Fatalf("main Read: %v", err)
	}
	if got, want := eventIDs(t, mainPage), []int64{mainFirst.ID, mainSecond.ID}; !reflect.DeepEqual(got, want) {
		t.Errorf("main event ids = %v, want %v", got, want)
	}
	integPage, err := integStream.Read(ctx, "0", time.Time{})
	if err != nil {
		t.Fatalf("integ Read: %v", err)
	}
	if got, want := eventIDs(t, integPage), []int64{integFirst.ID, integSecond.ID}; !reflect.DeepEqual(got, want) {
		t.Errorf("integ event ids = %v, want %v", got, want)
	}

	mainAhead, err := mainStream.Read(ctx, strconv.FormatInt(integSecond.ID, 10), time.Time{})
	if err != nil || !mainAhead.Truncated || len(mainAhead.Events) != 0 || mainAhead.Cursor != "0" {
		t.Errorf("main Read with other target id ahead = %+v, %v; want truncated cursor 0", mainAhead, err)
	}
	integFromMain, err := integStream.Read(ctx, strconv.FormatInt(mainSecond.ID, 10), time.Time{})
	if err != nil || integFromMain.Truncated || len(integFromMain.Events) != 1 ||
		integFromMain.Events[0].ID != strconv.FormatInt(integSecond.ID, 10) {
		t.Errorf("integ Read after other target id = %+v, %v; want only its own later event %d", integFromMain, err, integSecond.ID)
	}

	mainFloor, err := mainStream.Read(ctx, "0", base.Add(10*time.Minute))
	if err != nil || !mainFloor.Truncated || len(mainFloor.Events) != 0 ||
		mainFloor.Cursor != strconv.FormatInt(mainSecond.ID, 10) {
		t.Errorf("main notBefore floor = %+v, %v; want cursor %d without the other target's later id", mainFloor, err, mainSecond.ID)
	}
	integFloor, err := integStream.Read(ctx, "0", base.Add(2*time.Minute+30*time.Second))
	if err != nil || !integFloor.Truncated || len(integFloor.Events) != 0 ||
		integFloor.Cursor != strconv.FormatInt(integFirst.ID, 10) {
		t.Errorf("integ notBefore floor = %+v, %v; want cursor %d without the other target's later id", integFloor, err, integFirst.ID)
	}
}

// TestTrainEventTruncationWithCleanupAndNotBefore checks truncated cursors use max(C, F) without loops for cleanup and notBefore combinations.
func TestTrainEventTruncationWithCleanupAndNotBefore(t *testing.T) {
	ctx := context.Background()
	base := supportTestTime
	makeEvents := func(t *testing.T, env *readOnlyTestEnv) []Event {
		t.Helper()
		drafts := make([]EventDraft, 5)
		for i := range drafts {
			drafts[i] = pausedDraft(base.Add(time.Duration(i)*time.Minute), fmt.Sprintf("paused-%d", i))
		}
		return seedTrainEvents(t, env, "main", drafts...)
	}

	env := newReadOnlyTestEnv(t)
	seeded := makeEvents(t, env)
	stream := openTrainEventStream(t, env, `{"target":"main"}`)
	supportDeleteEventsThrough(t, env.db, env.svc.store, env.repo, "main", seeded[1].ID)

	early := base.Add(-time.Minute)
	page, err := stream.Read(ctx, "0", early)
	if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != strconv.FormatInt(seeded[1].ID, 10) {
		t.Fatalf("Read with C>0, F=0 = %+v, %v; want truncated cursor %d", page, err, seeded[1].ID)
	}
	page, err = stream.Read(ctx, page.Cursor, early)
	if err != nil || page.Truncated || len(page.Events) != 3 {
		t.Fatalf("Read after max(C,0) = %+v, %v; want three retained events without looping", page, err)
	}

	late := base.Add(10 * time.Minute)
	page, err = stream.Read(ctx, "0", late)
	if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != strconv.FormatInt(seeded[4].ID, 10) {
		t.Fatalf("Read with F>C = %+v, %v; want truncated cursor %d", page, err, seeded[4].ID)
	}
	page, err = stream.Read(ctx, page.Cursor, late)
	if err != nil || page.Truncated || len(page.Events) != 0 {
		t.Fatalf("Read after max(C,F) = %+v, %v; want empty not truncated", page, err)
	}

	envInconsistent := newReadOnlyTestEnv(t)
	inconsistent := makeEvents(t, envInconsistent)
	if err := envInconsistent.db.Table("targets").
		Where("repo = ? AND target = ?", envInconsistent.repo, "main").
		Update("cleaned_event_id", inconsistent[3].ID).Error; err != nil {
		t.Fatalf("setting cleaned_event_id above floor: %v", err)
	}
	inconsistentStream := openTrainEventStream(t, envInconsistent, `{"target":"main"}`)
	mid := base.Add(time.Minute + 30*time.Second)
	page, err = inconsistentStream.Read(ctx, "0", mid)
	if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != strconv.FormatInt(inconsistent[3].ID, 10) {
		t.Fatalf("Read with C>F>0 = %+v, %v; want truncated cursor C %d", page, err, inconsistent[3].ID)
	}
	page, err = inconsistentStream.Read(ctx, page.Cursor, mid)
	if err != nil || page.Truncated || len(page.Events) != 1 || page.Events[0].ID != strconv.FormatInt(inconsistent[4].ID, 10) {
		t.Fatalf("Read from max(C,F)=C = %+v, %v; want event %d without looping", page, err, inconsistent[4].ID)
	}
	page, err = inconsistentStream.Read(ctx, "bogus", mid)
	if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != strconv.FormatInt(inconsistent[3].ID, 10) {
		t.Fatalf("Read invalid cursor with C>F>0 = %+v, %v; want truncated cursor C %d", page, err, inconsistent[3].ID)
	}
}

// TestTrainEventReadAndLatestTemporaryFailures checks context cancellation and SQLite errors are temporary failures, not ended or invalid arguments.
func TestTrainEventReadAndLatestTemporaryFailures(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	seedTrainEvents(t, env, "main", pausedDraft(supportTestTime, "paused"))
	stream := openTrainEventStream(t, env, `{"target":"main"}`)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := stream.Latest(canceled); err == nil || errors.Is(err, events.ErrEnded) || errors.Is(err, events.ErrInvalidArguments) {
		t.Errorf("Latest with canceled context error = %v, want temporary error", err)
	}
	if _, err := stream.Read(canceled, "0", time.Time{}); err == nil || errors.Is(err, events.ErrEnded) || errors.Is(err, events.ErrInvalidArguments) {
		t.Errorf("Read with canceled context error = %v, want temporary error", err)
	}

	injected := errors.New("injected sqlite failure")
	const callbackName = "test:train_event_injected_failure"
	env.db.Callback().Query().Before("gorm:query").Register(callbackName, func(queryDB *gorm.DB) {
		queryDB.AddError(injected)
	})
	t.Cleanup(func() { env.db.Callback().Query().Remove(callbackName) })
	if _, err := stream.Latest(context.Background()); !errors.Is(err, injected) || errors.Is(err, events.ErrEnded) || errors.Is(err, events.ErrInvalidArguments) {
		t.Errorf("Latest with injected failure error = %v, want wrapping %v as temporary", err, injected)
	}
	if _, err := stream.Read(context.Background(), "0", time.Time{}); !errors.Is(err, injected) || errors.Is(err, events.ErrEnded) || errors.Is(err, events.ErrInvalidArguments) {
		t.Errorf("Read with injected failure error = %v, want wrapping %v as temporary", err, injected)
	}
}

// TestTrainEventFinalCursorFailureFallsBackToKnownCursor checks a failed stop-cursor query finalizes the actor's known cursor and excludes new actor events.
func TestTrainEventFinalCursorFailureFallsBackToKnownCursor(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	ctx := context.Background()
	committed, err := env.actor.commit(ctx, func(tx *gorm.DB, batch *eventBatch) error {
		batch.Add(EventDraft{
			Type:    "target_paused",
			At:      supportTestTime,
			Payload: map[string]any{"reason": "old", "requested_by": "tester"},
		})
		return nil
	})
	if err != nil || len(committed.Events) != 1 {
		t.Fatalf("committing old event = (%+v, %v)", committed, err)
	}
	oldEvent := committed.Events[0]
	oldActor := env.actor
	stream := openTrainEventStream(t, env, `{"target":"main"}`)

	injected := errors.New("injected stop cursor failure")
	failQueries := true
	failedQueries := 0
	const callbackName = "test:train_event_stop_cursor_failure"
	env.db.Callback().Query().Before("gorm:query").Register(callbackName, func(queryDB *gorm.DB) {
		if !failQueries || queryDB.Statement.Table != "targets" {
			return
		}
		failedQueries++
		queryDB.AddError(injected)
	})
	env.svc.retireActor(oldActor)
	failQueries = false
	env.db.Callback().Query().Remove(callbackName)
	waitActorDone(t, oldActor)
	if failedQueries == 0 {
		t.Fatal("stop cursor capture did not issue the injected failing target query")
	}
	if cursor, ok := oldActor.finalCursor(); !ok || cursor != oldEvent.ID {
		t.Fatalf("finalCursor after failed capture = (%d, %v), want (%d, true)", cursor, ok, oldEvent.ID)
	}

	env.gh.setBranch("main", "head-main")
	newActor, perr := env.svc.actorFor(ctx, "main", targetAutoRegister)
	if perr != nil {
		t.Fatalf("registering new main actor: %v", perr)
	}
	if newActor == oldActor {
		t.Fatal("re-registration reused the retired actor")
	}
	nextCommit, err := newActor.commit(ctx, func(tx *gorm.DB, batch *eventBatch) error {
		batch.Add(EventDraft{
			Type:    "target_paused",
			At:      supportTestTime.Add(time.Minute),
			Payload: map[string]any{"reason": "new-actor", "requested_by": "tester"},
		})
		return nil
	})
	if err != nil || len(nextCommit.Events) != 1 {
		t.Fatalf("committing new actor event = (%+v, %v)", nextCommit, err)
	}
	oldActor.captureFinalCursor()
	if cursor, ok := oldActor.finalCursor(); !ok || cursor != oldEvent.ID {
		t.Fatalf("later capture changed finalCursor = (%d, %v), want (%d, true)", cursor, ok, oldEvent.ID)
	}

	page, err := stream.Read(ctx, "0", time.Time{})
	if err != nil || len(page.Events) != 1 || page.Events[0].ID != strconv.FormatInt(oldEvent.ID, 10) || page.Cursor != strconv.FormatInt(oldEvent.ID, 10) {
		t.Fatalf("old subscription Read = (%+v, %v), want only old event %d", page, err, oldEvent.ID)
	}
	page, err = stream.Read(ctx, page.Cursor, time.Time{})
	if !errors.Is(err, events.ErrEnded) {
		t.Fatalf("old subscription second Read = (%+v, %v), want ErrEnded without new actor event %d", page, err, nextCommit.Events[0].ID)
	}
}

func markTrainEventTargetInvalid(t *testing.T, env *readOnlyTestEnv, target string, invalid bool) {
	t.Helper()
	var value any
	if invalid {
		value = supportTestTime
	}
	if err := env.db.Table("targets").Where("repo = ? AND target = ?", env.repo, target).Update("invalid_at", value).Error; err != nil {
		t.Fatalf("updating invalid_at for %s: %v", target, err)
	}
}

// TestTrainEventEndedSemantics checks ended draining, sticky endings, old actor isolation and Changed wakeup on ending.
func TestTrainEventEndedSemantics(t *testing.T) {
	ctx := context.Background()

	t.Run("valid target with no events returns empty page", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		stream := openTrainEventStream(t, env, `{"target":"main"}`)
		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 0 || page.More || page.Truncated || page.Cursor != "0" {
			t.Fatalf("Read = %+v, %v; want empty page", page, err)
		}
	})

	t.Run("target_missing delivered before ErrEnded", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		stream := openTrainEventStream(t, env, `{"target":"main"}`)
		missing := seedTrainEvents(t, env, "main", draftForEventType("target_missing", supportTestTime, 0))[0]
		markTrainEventTargetInvalid(t, env, "main", true)
		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 1 || page.Events[0].ID != strconv.FormatInt(missing.ID, 10) {
			t.Fatalf("Read before end = %+v, %v; want target_missing %d", page, err, missing.ID)
		}
		page, err = stream.Read(ctx, page.Cursor, time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("Read after target_missing = (%+v, %v), want ErrEnded", page, err)
		}
	})

	t.Run("invalid target with all events filtered ends immediately", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		stream := openTrainEventStream(t, env, `{"target":"main","types":["target_missing"]}`)
		seedTrainEvents(t, env, "main", pausedDraft(supportTestTime, "filtered"))
		markTrainEventTargetInvalid(t, env, "main", true)
		page, err := stream.Read(ctx, "0", time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("Read = (%+v, %v), want ErrEnded", page, err)
		}
	})

	t.Run("invalid target with 201 filtered events ends after draining", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		drafts := make([]EventDraft, 201)
		for i := range drafts {
			drafts[i] = pausedDraft(supportTestTime.Add(time.Duration(i)*time.Second), "filtered")
		}
		seeded := seedTrainEvents(t, env, "main", drafts...)
		stream := openTrainEventStream(t, env, `{"target":"main","types":["target_missing"]}`)
		markTrainEventTargetInvalid(t, env, "main", true)
		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 0 || !page.More || page.Cursor != strconv.FormatInt(seeded[199].ID, 10) {
			t.Fatalf("first page = %+v, %v; want empty More cursor %d", page, err, seeded[199].ID)
		}
		page, err = stream.Read(ctx, page.Cursor, time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("second page = (%+v, %v), want ErrEnded", page, err)
		}
	})

	t.Run("old subscription stays ended after target recovers", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		event := seedTrainEvents(t, env, "main", pausedDraft(supportTestTime, "before"))[0]
		stream := openTrainEventStream(t, env, `{"target":"main"}`)
		markTrainEventTargetInvalid(t, env, "main", true)
		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 1 {
			t.Fatalf("Read before recovery = %+v, %v", page, err)
		}
		markTrainEventTargetInvalid(t, env, "main", false)
		seedTrainEvents(t, env, "main", pausedDraft(supportTestTime.Add(time.Minute), "after"))
		page, err = stream.Read(ctx, strconv.FormatInt(event.ID, 10), time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("Read after recovery = (%+v, %v), want ErrEnded", page, err)
		}
	})

	t.Run("target row deleted returns ErrEnded", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		stream := openTrainEventStream(t, env, `{"target":"main"}`)
		if err := env.db.Exec("DELETE FROM events WHERE repo = ? AND target = ?", env.repo, "main").Error; err != nil {
			t.Fatalf("deleting events: %v", err)
		}
		if err := env.db.Exec("DELETE FROM targets WHERE repo = ? AND target = ?", env.repo, "main").Error; err != nil {
			t.Fatalf("deleting target row: %v", err)
		}
		page, err := stream.Read(ctx, "0", time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("Read after target row deletion = (%+v, %v), want ErrEnded", page, err)
		}
	})

	t.Run("deleted target row uses old actor stop cursor as range", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		seeded := seedTrainEvents(t, env, "main",
			pausedDraft(supportTestTime, "one"),
			pausedDraft(supportTestTime.Add(time.Minute), "two"),
			pausedDraft(supportTestTime.Add(2*time.Minute), "three"),
		)
		oldActor := env.actor
		stream := openTrainEventStream(t, env, `{"target":"main"}`)
		env.svc.retireActor(oldActor)
		waitActorDone(t, oldActor)
		if err := env.db.Exec("DELETE FROM targets WHERE repo = ? AND target = ?", env.repo, "main").Error; err != nil {
			t.Fatalf("deleting target row: %v", err)
		}
		limit := strconv.FormatInt(seeded[2].ID, 10)

		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 3 || page.Cursor != limit || page.More || page.Truncated {
			t.Fatalf("Read(0) after target deletion = (%+v, %v), want three events cursor %s", page, err, limit)
		}
		page, err = stream.Read(ctx, strconv.FormatInt(seeded[0].ID, 10), time.Time{})
		if err != nil || len(page.Events) != 2 || page.Cursor != limit || page.More || page.Truncated {
			t.Fatalf("Read(after>0) after target deletion = (%+v, %v), want two remaining events cursor %s", page, err, limit)
		}
		page, err = stream.Read(ctx, page.Cursor, time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("Read(at limit) after target deletion = (%+v, %v), want ErrEnded", page, err)
		}
		page, err = stream.Read(ctx, strconv.FormatInt(seeded[2].ID+1, 10), time.Time{})
		if err != nil || !page.Truncated || len(page.Events) != 0 || page.Cursor != limit {
			t.Fatalf("Read(ahead of limit) after target deletion = (%+v, %v), want truncated cursor %s", page, err, limit)
		}
		page, err = stream.Read(ctx, page.Cursor, time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("Read after truncated cursor = (%+v, %v), want ErrEnded without a loop", page, err)
		}
	})

	t.Run("Changed closes when ending is observed", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		stream := openTrainEventStream(t, env, `{"target":"main"}`)
		missing := seedTrainEvents(t, env, "main", draftForEventType("target_missing", supportTestTime, 0))[0]
		markTrainEventTargetInvalid(t, env, "main", true)
		changed := stream.Changed()
		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 1 || page.Events[0].ID != strconv.FormatInt(missing.ID, 10) || page.More {
			t.Fatalf("Read triggering ending = (%+v, %v), want one target_missing event", page, err)
		}
		select {
		case <-changed:
		case <-time.After(200 * time.Millisecond):
			t.Fatal("Changed channel did not close within 200ms after ending was observed")
		}
		select {
		case <-stream.Changed():
		default:
			t.Fatal("Changed after ending observation is not already closed")
		}
		page, err = stream.Read(ctx, page.Cursor, time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("Read after Changed closed = (%+v, %v), want ErrEnded", page, err)
		}
	})

	t.Run("old subscription drains old events when a new actor was created", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		before := seedTrainEvents(t, env, "main", pausedDraft(supportTestTime, "before"))[0]
		oldActor := env.actor
		stream := openTrainEventStream(t, env, `{"target":"main"}`)
		missing := seedTrainEvents(t, env, "main", draftForEventType("target_missing", supportTestTime.Add(time.Minute), 0))[0]
		markTrainEventTargetInvalid(t, env, "main", true)
		env.svc.retireActor(oldActor)
		waitActorDone(t, oldActor)
		markTrainEventTargetInvalid(t, env, "main", false)
		env.gh.setBranch("main", "head-main")
		newActor, perr := env.svc.actorFor(ctx, "main", targetAutoRegister)
		if perr != nil {
			t.Fatalf("registering new main actor: %v", perr)
		}
		if newActor == oldActor {
			t.Fatal("re-registration reused the retired actor")
		}
		newEvent := seedTrainEvents(t, env, "main", pausedDraft(supportTestTime.Add(2*time.Minute), "new-actor"))[0]
		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 2 || page.More || page.Cursor != strconv.FormatInt(missing.ID, 10) {
			t.Fatalf("old subscription Read = (%+v, %v), want before event %d and target_missing %d cursor %d",
				page, err, before.ID, missing.ID, missing.ID)
		}
		if page.Events[0].ID != strconv.FormatInt(before.ID, 10) || page.Events[1].ID != strconv.FormatInt(missing.ID, 10) {
			t.Errorf("old subscription events = %v, want %d and %d (not new actor event %d)",
				page.Events, before.ID, missing.ID, newEvent.ID)
		}
		page, err = stream.Read(ctx, page.Cursor, time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("second old subscription Read = (%+v, %v), want ErrEnded", page, err)
		}
	})

	t.Run("old subscription drains multi-page events before ending after new actor", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		drafts := make([]EventDraft, 240)
		for i := range drafts {
			drafts[i] = pausedDraft(supportTestTime.Add(time.Duration(i)*time.Second), fmt.Sprintf("old-%d", i))
		}
		oldEvents := seedTrainEvents(t, env, "main", drafts...)
		oldActor := env.actor
		stream := openTrainEventStream(t, env, `{"target":"main"}`)
		missing := seedTrainEvents(t, env, "main", draftForEventType("target_missing", supportTestTime.Add(4*time.Minute), 0))[0]
		markTrainEventTargetInvalid(t, env, "main", true)
		env.svc.retireActor(oldActor)
		waitActorDone(t, oldActor)
		markTrainEventTargetInvalid(t, env, "main", false)
		env.gh.setBranch("main", "head-main")
		if _, perr := env.svc.actorFor(ctx, "main", targetAutoRegister); perr != nil {
			t.Fatalf("registering new main actor: %v", perr)
		}
		newEvent := seedTrainEvents(t, env, "main", pausedDraft(supportTestTime.Add(5*time.Minute), "new-actor"))[0]
		wantIDs := make([]string, 0, len(oldEvents)+1)
		for _, event := range oldEvents {
			wantIDs = append(wantIDs, strconv.FormatInt(event.ID, 10))
		}
		wantIDs = append(wantIDs, strconv.FormatInt(missing.ID, 10))

		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 200 || !page.More || page.Cursor != wantIDs[199] {
			t.Fatalf("old subscription first page = %d events cursor=%q more=%v err=%v, want 200 cursor %s",
				len(page.Events), page.Cursor, page.More, err, wantIDs[199])
		}
		collected := make([]string, 0, len(wantIDs))
		collect := func(page events.Page) {
			for _, event := range page.Events {
				if event.ID == strconv.FormatInt(newEvent.ID, 10) {
					t.Errorf("old subscription returned new actor event %d", newEvent.ID)
				}
				collected = append(collected, event.ID)
			}
		}
		collect(page)
		page, err = stream.Read(ctx, page.Cursor, time.Time{})
		if err != nil || len(page.Events) != 41 || page.More || page.Cursor != strconv.FormatInt(missing.ID, 10) {
			t.Fatalf("old subscription second page = %d events cursor=%q more=%v err=%v, want 41 cursor %d",
				len(page.Events), page.Cursor, page.More, err, missing.ID)
		}
		collect(page)
		if !reflect.DeepEqual(collected, wantIDs) {
			t.Errorf("old subscription collected %v, want %v", collected, wantIDs)
		}
		page, err = stream.Read(ctx, page.Cursor, time.Time{})
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("old subscription after draining = (%+v, %v), want ErrEnded", page, err)
		}
	})

	t.Run("actor stopping delivers remaining events then ends", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		event := seedTrainEvents(t, env, "main", pausedDraft(supportTestTime, "before"))[0]
		stream := openTrainEventStream(t, env, `{"target":"main"}`)
		started := make(chan struct{})
		release := make(chan struct{})
		if err := env.actor.submit(func() error {
			close(started)
			<-release
			return nil
		}); err != nil {
			t.Fatalf("blocking actor task: %v", err)
		}
		select {
		case <-started:
		case <-time.After(testHangTimeout):
			t.Fatal("actor task did not start")
		}
		env.actor.beginStop()
		page, err := stream.Read(ctx, "0", time.Time{})
		if err != nil || len(page.Events) != 1 || page.Events[0].ID != strconv.FormatInt(event.ID, 10) {
			close(release)
			t.Fatalf("Read after beginStop = %+v, %v; want remaining event", page, err)
		}
		page, err = stream.Read(ctx, page.Cursor, time.Time{})
		close(release)
		if !errors.Is(err, events.ErrEnded) {
			t.Fatalf("second Read after beginStop = (%+v, %v), want ErrEnded", page, err)
		}
		waitActorDone(t, env.actor)
	})
}

func waitActorDone(t *testing.T, actor *targetActor) {
	t.Helper()
	select {
	case <-actor.done:
	case <-time.After(testHangTimeout):
		t.Fatal("actor did not stop within testHangTimeout")
	}
}

// TestTrainEventReadsAreReadOnly checks every Latest and Read query runs in one read-only transaction without holding a write lock.
func TestTrainEventReadsAreReadOnly(t *testing.T) {
	env := newReadOnlyTestEnv(t)
	event := seedTrainEvents(t, env, "main", pausedDraft(supportTestTime, "paused"))[0]
	stream := openTrainEventStream(t, env, `{"target":"main"}`)
	ctx := context.Background()

	pool, err := env.db.DB()
	if err != nil {
		t.Fatalf("reaching test connection pool: %v", err)
	}
	probeCtx, probeCancel := context.WithTimeout(ctx, testHangTimeout)
	defer probeCancel()
	probeConn, err := pool.Conn(probeCtx)
	if err != nil {
		t.Fatalf("taking probe connection: %v", err)
	}
	defer func() { _ = probeConn.Close() }()
	if _, err := probeConn.ExecContext(probeCtx, "PRAGMA busy_timeout = 0"); err != nil {
		t.Fatalf("disabling probe busy timeout: %v", err)
	}
	probe := &readOnlyWriteLockProbe{conn: probeConn}
	var trackerMu sync.Mutex
	txCounts := map[*sql.Tx]int{}
	outsideTx := 0
	resetTracker := func() {
		trackerMu.Lock()
		txCounts = map[*sql.Tx]int{}
		outsideTx = 0
		trackerMu.Unlock()
	}
	trackerSnapshot := func() (int, int, int) {
		trackerMu.Lock()
		defer trackerMu.Unlock()
		total := 0
		for _, count := range txCounts {
			total += count
		}
		return total, len(txCounts), outsideTx
	}
	const callbackName = "test:train_event_read_only_probe"
	observeQuery := func(queryDB *gorm.DB) {
		tx, ok := queryDB.Statement.ConnPool.(*sql.Tx)
		trackerMu.Lock()
		if !ok {
			outsideTx++
		} else {
			txCounts[tx]++
		}
		trackerMu.Unlock()
		if !ok {
			return
		}
		probe.observe()
	}
	env.db.Callback().Query().After("gorm:query").Register(callbackName, observeQuery)
	env.db.Callback().Row().After("gorm:row").Register(callbackName, observeQuery)

	probe.arm()
	resetTracker()
	if _, err := stream.Latest(ctx); err != nil {
		t.Fatalf("Latest: %v", err)
	}
	probe.requireNoWriteLock(t, "Latest")
	if total, txKind, outside := trackerSnapshot(); total != 1 || txKind != 1 || outside != 0 {
		t.Errorf("Latest queries = %d in %d transactions, %d outside a transaction; want one transaction", total, txKind, outside)
	}
	probe.arm()
	resetTracker()
	page, err := stream.Read(ctx, "0", supportTestTime)
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("Read = (%+v, %v), want one event", page, err)
	}
	probe.requireNoWriteLock(t, "Read")
	if total, txKind, outside := trackerSnapshot(); total != 3 || txKind != 1 || outside != 0 {
		t.Errorf("Read queries = %d in %d transactions, %d outside a transaction; want target, floor and events queries all in one transaction", total, txKind, outside)
	}
	env.db.Callback().Query().Remove(callbackName)
	env.db.Callback().Row().Remove(callbackName)

	beforeEvents, err := env.svc.store.eventsAfter(env.db, env.repo, "main", 0, 0, 0)
	if err != nil {
		t.Fatalf("reading events before lock: %v", err)
	}
	beforeRow, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("reading target before lock: found=%v err=%v", found, err)
	}
	beforeBranchHeadCalls := env.gh.totalBranchHeadCalls()
	holdWALWriteLock(t, env.db, env.repo, "main")

	callUnderWriteLock(t, "Latest", func(callCtx context.Context) error {
		got, err := stream.Latest(callCtx)
		if err == nil && got != strconv.FormatInt(event.ID, 10) {
			err = fmt.Errorf("Latest = %q, want %d", got, event.ID)
		}
		return err
	})
	callUnderWriteLock(t, "Read", func(callCtx context.Context) error {
		got, err := stream.Read(callCtx, "0", time.Time{})
		if err == nil && (len(got.Events) != 1 || got.Events[0].ID != strconv.FormatInt(event.ID, 10)) {
			err = fmt.Errorf("Read = %+v, want one event %d", got, event.ID)
		}
		return err
	})

	if got := env.gh.totalBranchHeadCalls(); got != beforeBranchHeadCalls {
		t.Errorf("branch head calls during read-only subscription reads = %d, want %d", got, beforeBranchHeadCalls)
	}
	afterEvents, err := env.svc.store.eventsAfter(env.db, env.repo, "main", 0, 0, 0)
	if err != nil {
		t.Fatalf("reading events after lock: %v", err)
	}
	if !reflect.DeepEqual(beforeEvents, afterEvents) {
		t.Errorf("events changed during read-only reads: before=%+v after=%+v", beforeEvents, afterEvents)
	}
	afterRow, found, err := env.svc.store.targetByKey(env.db, env.repo, "main")
	if err != nil || !found {
		t.Fatalf("reading target after lock: found=%v err=%v", found, err)
	}
	if afterRow.LastCursor != beforeRow.LastCursor || afterRow.CleanedEventID != beforeRow.CleanedEventID {
		t.Errorf("target row changed: before cursor=%d cleaned=%d after cursor=%d cleaned=%d",
			beforeRow.LastCursor, beforeRow.CleanedEventID, afterRow.LastCursor, afterRow.CleanedEventID)
	}
}

// TestTrainEventLatest checks Latest reads last_cursor for present, invalid and missing target rows.
func TestTrainEventLatest(t *testing.T) {
	ctx := context.Background()
	env := newReadOnlyTestEnv(t)
	stream := openTrainEventStream(t, env, `{"target":"main"}`)
	latest, err := stream.Latest(ctx)
	if err != nil || latest != "0" {
		t.Fatalf("Latest with no events = (%q, %v), want 0", latest, err)
	}
	seeded := seedTrainEvents(t, env, "main", pausedDraft(supportTestTime, "paused"))
	latest, err = stream.Latest(ctx)
	if err != nil || latest != strconv.FormatInt(seeded[0].ID, 10) {
		t.Fatalf("Latest with events = (%q, %v), want %d", latest, err, seeded[0].ID)
	}
	markTrainEventTargetInvalid(t, env, "main", true)
	latest, err = stream.Latest(ctx)
	if err != nil || latest != strconv.FormatInt(seeded[0].ID, 10) {
		t.Fatalf("Latest with invalid target = (%q, %v), want %d", latest, err, seeded[0].ID)
	}

	missingEnv := newReadOnlyTestEnv(t)
	if err := missingEnv.db.Exec("DELETE FROM events WHERE repo = ? AND target = ?", missingEnv.repo, "main").Error; err != nil {
		t.Fatalf("deleting events: %v", err)
	}
	if err := missingEnv.db.Exec("DELETE FROM targets WHERE repo = ? AND target = ?", missingEnv.repo, "main").Error; err != nil {
		t.Fatalf("deleting target row: %v", err)
	}
	missingStream := &trainEventStream{source: &trainEventSource{svc: missingEnv.svc}, target: "main", actor: missingEnv.actor}
	latest, err = missingStream.Latest(ctx)
	if err != nil || latest != "0" {
		t.Fatalf("Latest without target row = (%q, %v), want 0", latest, err)
	}
}

// TestTrainEventWakeAndClose checks commits wake Changed, Read sees the event, and Close does not leak goroutines.
func TestTrainEventWakeAndClose(t *testing.T) {
	ctx := context.Background()
	env := newReadOnlyTestEnv(t)
	stream := openTrainEventStream(t, env, `{"target":"main"}`)
	signal := stream.Changed()
	committedAt := supportTestTime.Add(time.Minute)
	if _, err := env.actor.commit(ctx, func(tx *gorm.DB, batch *eventBatch) error {
		batch.Add(EventDraft{
			Type:    "target_paused",
			At:      committedAt,
			Payload: map[string]any{"reason": "committed", "requested_by": "tester"},
		})
		return nil
	}); err != nil {
		t.Fatalf("committing event: %v", err)
	}
	select {
	case <-signal:
	case <-time.After(2 * time.Second):
		t.Fatal("Changed channel was not closed after commit")
	}
	page, err := stream.Read(ctx, "0", time.Time{})
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("Read after commit = (%+v, %v), want one event", page, err)
	}
	raw := page.Events[0].Payload.(json.RawMessage)
	if !strings.Contains(string(raw), `"reason":"committed"`) {
		t.Errorf("committed event payload = %s", raw)
	}

	before := runtime.NumGoroutine()
	for range 10 {
		s := openTrainEventStream(t, env, `{"target":"main"}`)
		s.Close()
		s.Close()
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Errorf("goroutines after Open/Close = %d, want at most %d", after, before)
	}
}

// TestTrainEventActorStopAndRetireWake checks beginStop and retireActor close the event signal within 200ms while a task is blocked.
func TestTrainEventActorStopAndRetireWake(t *testing.T) {
	t.Run("beginStop", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		started := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		defer unblock()
		if err := env.actor.submit(func() error {
			close(started)
			<-release
			return nil
		}); err != nil {
			t.Fatalf("submitting blocking actor task: %v", err)
		}
		select {
		case <-started:
		case <-time.After(testHangTimeout):
			t.Fatal("blocking actor task did not start")
		}
		signal := env.actor.eventSignal()
		env.actor.beginStop()
		select {
		case <-signal:
		case <-time.After(200 * time.Millisecond):
			t.Fatal("beginStop did not close the event signal within 200ms")
		}
		unblock()
		waitActorDone(t, env.actor)
	})

	t.Run("retireActor", func(t *testing.T) {
		env := newReadOnlyTestEnv(t)
		started := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		defer unblock()
		if err := env.actor.submit(func() error {
			close(started)
			<-release
			return nil
		}); err != nil {
			t.Fatalf("submitting blocking actor task: %v", err)
		}
		select {
		case <-started:
		case <-time.After(testHangTimeout):
			t.Fatal("blocking actor task did not start")
		}
		signal := env.actor.eventSignal()
		env.svc.retireActor(env.actor)
		select {
		case <-signal:
		case <-time.After(200 * time.Millisecond):
			t.Fatal("retireActor did not close the event signal within 200ms")
		}
		unblock()
		waitActorDone(t, env.actor)
	})
}

type trainEventRegistryCall struct {
	name   string
	source events.Source
}

type trainEventTestRegistry struct {
	mu       sync.Mutex
	calls    []trainEventRegistryCall
	attempts int
	err      error
	closed   bool
}

func (r *trainEventTestRegistry) open() {
	r.mu.Lock()
	r.closed = false
	r.mu.Unlock()
}

func (r *trainEventTestRegistry) close() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
}

func (r *trainEventTestRegistry) Register(name string, source events.Source) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.attempts++
	if r.closed {
		return errors.New("event registry is closed")
	}
	if r.err != nil {
		return r.err
	}
	if source == nil {
		return errors.New("event source is nil")
	}
	for _, call := range r.calls {
		if call.name == name {
			return fmt.Errorf("event type %q is already registered", name)
		}
	}
	r.calls = append(r.calls, trainEventRegistryCall{name: name, source: source})
	return nil
}

func (r *trainEventTestRegistry) entries() []trainEventRegistryCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]trainEventRegistryCall(nil), r.calls...)
}

func (r *trainEventTestRegistry) attemptCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attempts
}

func trainEventRouterRegistry(t *testing.T, registry events.Registry) (*core.Registry, *integrationRecordingEndpoint) {
	t.Helper()
	endpoint := &integrationRecordingEndpoint{}
	reg := integrationRouterRegistry(integrationRecordingRouter{
		endpoints: map[string]speedhttp.Endpoint{"api": endpoint},
	})
	if registry != nil {
		reg.Register(core.Module{
			Name: "test-mcp-events",
			Provides: []core.Provision{
				{Token: (*events.Registry)(nil), Exclusive: true},
			},
		})
		reg.Supply(registry, "test-mcp-events")
	}
	return reg, endpoint
}

// TestTrainEventModuleRegistryWiring checks optional events.Registry discovery, registration errors and Init/Start order.
func TestTrainEventModuleRegistryWiring(t *testing.T) {
	ctx := context.Background()
	mod := Module()

	t.Run("registry absent", func(t *testing.T) {
		reg, endpoint := trainEventRouterRegistry(t, nil)
		if err := mod.Init(ctx, reg, &Service{}); err != nil {
			t.Fatalf("Init without events registry: %v", err)
		}
		if len(endpoint.routes) != 12 {
			t.Errorf("Init registered %d routes, want 12", len(endpoint.routes))
		}
	})

	t.Run("typed nil registry is absent", func(t *testing.T) {
		var registry *trainEventTestRegistry
		reg, endpoint := trainEventRouterRegistry(t, registry)
		if err := mod.Init(ctx, reg, &Service{}); err != nil {
			t.Fatalf("Init with typed nil events registry: %v", err)
		}
		if len(endpoint.routes) != 12 {
			t.Errorf("Init registered %d routes, want 12", len(endpoint.routes))
		}
	})

	t.Run("registry receives train.event source", func(t *testing.T) {
		registry := &trainEventTestRegistry{}
		reg, endpoint := trainEventRouterRegistry(t, registry)
		svc := &Service{}
		if err := mod.Init(ctx, reg, svc); err != nil {
			t.Fatalf("Init with events registry: %v", err)
		}
		if len(endpoint.routes) != 12 {
			t.Errorf("Init registered %d routes, want 12", len(endpoint.routes))
		}
		entries := registry.entries()
		if len(entries) != 1 || entries[0].name != trainEventType.Name {
			t.Fatalf("registry entries = %+v, want one under %q", entries, trainEventType.Name)
		}
		source, ok := entries[0].source.(*trainEventSource)
		if !ok || source.svc != svc {
			t.Errorf("registered source = %T (%+v), want *trainEventSource bound to service", entries[0].source, entries[0].source)
		}
	})

	t.Run("registration error fails Init", func(t *testing.T) {
		wantErr := errors.New("registration refused")
		registry := &trainEventTestRegistry{err: wantErr}
		reg, _ := trainEventRouterRegistry(t, registry)
		err := mod.Init(ctx, reg, &Service{})
		if !errors.Is(err, wantErr) {
			t.Errorf("Init error = %v, want wrapping %v", err, wantErr)
		}
		if len(registry.entries()) != 0 {
			t.Errorf("registry entries = %+v, want none", registry.entries())
		}
	})

	t.Run("duplicate Init and closed registry", func(t *testing.T) {
		registry := &trainEventTestRegistry{}
		reg, _ := trainEventRouterRegistry(t, registry)
		if err := mod.Init(ctx, reg, &Service{}); err != nil {
			t.Fatalf("first Init: %v", err)
		}
		if err := mod.Init(ctx, reg, &Service{}); err == nil {
			t.Fatal("second Init succeeded, want duplicate registration failure")
		}
		registry.close()
		if err := mod.Start(ctx, reg, nil); err != nil {
			t.Errorf("Start with closed registry = %v, want nil", err)
		}
		if got := registry.attemptCount(); got != 2 {
			t.Errorf("Register attempts after nil Start = %d, want 2", got)
		}
		if err := mod.Init(ctx, reg, &Service{}); err == nil {
			t.Fatal("Init with closed registry succeeded, want failure")
		}
		if err := mod.Init(ctx, reg, nil); err != nil {
			t.Errorf("Init with nil instance = %v, want nil", err)
		}
	})

	t.Run("Init opens registration and Start does not register after close", func(t *testing.T) {
		cfg := supportTestConfig()
		gh := newFakeGitHub()
		gh.setBranch("main", "head-main")
		clk := newTestClock(supportTestTime)
		svc, _ := newSupportTestServiceWithDB(t, cfg, gh, clk, newWALStoreTestDB(t))
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
			defer cancel()
			_ = svc.Stop(cleanupCtx)
		})
		registry := &trainEventTestRegistry{}
		reg, endpoint := trainEventRouterRegistry(t, registry)
		registry.open()
		if err := mod.Init(ctx, reg, svc); err != nil {
			t.Fatalf("Init while registry open: %v", err)
		}
		if len(endpoint.routes) != 12 {
			t.Errorf("Init registered %d routes, want 12", len(endpoint.routes))
		}
		if got := registry.attemptCount(); got != 1 || len(registry.entries()) != 1 {
			t.Fatalf("after Init attempts=%d entries=%+v, want 1 and one entry", got, registry.entries())
		}
		registry.close()
		if err := mod.Start(ctx, reg, svc); err != nil {
			t.Fatalf("Start after registry close: %v", err)
		}
		if !integrationServiceStarted(svc) {
			t.Error("service is not started after Module.Start")
		}
		if got := registry.attemptCount(); got != 1 {
			t.Errorf("Start attempted Register %d times, want only the one Init call", got)
		}
		if err := mod.Stop(ctx, reg, svc); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := mod.Init(ctx, reg, svc); err == nil {
			t.Fatal("Init after registry close succeeded, want registration failure")
		}
		if got := registry.attemptCount(); got != 2 {
			t.Errorf("Init after close attempts = %d, want 2", got)
		}
	})
}

type trainEventStatementLogger struct {
	handler *captureLogHandler
}

func (l *trainEventStatementLogger) LogMode(gormlogger.LogLevel) gormlogger.Interface { return l }
func (l *trainEventStatementLogger) Info(context.Context, string, ...any)             {}
func (l *trainEventStatementLogger) Warn(context.Context, string, ...any)             {}
func (l *trainEventStatementLogger) Error(context.Context, string, ...any)            {}

func (l *trainEventStatementLogger) Trace(ctx context.Context, _ time.Time, fc func() (string, int64), err error) {
	if err == nil || errors.Is(err, gorm.ErrRecordNotFound) {
		return
	}
	statement, _ := fc()
	record := slog.NewRecord(time.Now(), slog.LevelError, "statement failed", 0)
	record.AddAttrs(slog.String("classes", err.Error()), slog.String("statement", statement))
	_ = l.handler.Handle(ctx, record)
}

func newTrainEventCaptureEnv(t *testing.T) (*readOnlyTestEnv, *captureLogHandler) {
	t.Helper()
	capture := &captureLogHandler{}
	cfg := supportTestConfig()
	gh := newFakeGitHub()
	gh.setBranch("main", "head-main")
	clk := newTestClock(supportTestTime)
	dsn := filepath.Join(t.TempDir(), "train-event-cancel.db") + "?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	runSpeedMigrations(t, dsn)
	db, err := gorm.Open(sqlite.Dialector(dsn), &gorm.Config{Logger: &trainEventStatementLogger{handler: capture}})
	if err != nil {
		t.Fatalf("opening capture database: %v", err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatalf("reaching capture database pool: %v", err)
	}
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("closing capture database pool: %v", err)
		}
	})
	svc, db := newSupportTestServiceWithDB(t, cfg, gh, clk, db)
	svc.logger = slog.New(capture)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	actor, perr := svc.actorFor(context.Background(), "main", targetAutoRegister)
	if perr != nil {
		t.Fatalf("registering main target: %v", perr)
	}
	env := &readOnlyTestEnv{
		actorTestEnv: &actorTestEnv{svc: svc, db: db, gh: gh, clk: clk, cfg: cfg, repo: svc.repoKey(), now: supportTestTime},
		actor:        actor,
	}
	return env, capture
}

func installTrainEventQueryCancel(t *testing.T, db *gorm.DB, name string, cancel context.CancelFunc) <-chan struct{} {
	t.Helper()
	entered := make(chan struct{})
	var once sync.Once
	db.Callback().Query().Before("gorm:query").Register(name, func(queryDB *gorm.DB) {
		if _, ok := queryDB.Statement.ConnPool.(*sql.Tx); !ok {
			return
		}
		once.Do(func() {
			cancel()
			close(entered)
		})
	})
	t.Cleanup(func() { db.Callback().Query().Remove(name) })
	return entered
}

func requireNoTrainEventStatementFailedLog(t *testing.T, capture *captureLogHandler) {
	t.Helper()
	for _, record := range capture.snapshot() {
		if record.msg == "statement failed" && record.level >= slog.LevelError {
			t.Errorf("captured statement failed ERROR: %+v", record)
		}
	}
}

// TestTrainEventSourceReadsSurviveCallerCancelWithoutStatementErrors checks Read and Latest finish their read-only queries when the caller cancels and then return the context error without statement failed ERROR logs.
func TestTrainEventSourceReadsSurviveCallerCancelWithoutStatementErrors(t *testing.T) {
	env, capture := newTrainEventCaptureEnv(t)
	seedTrainEvents(t, env, "main", pausedDraft(supportTestTime, "paused"))
	stream := openTrainEventStream(t, env, `{"target":"main"}`)

	readCtx, cancelRead := context.WithCancel(context.Background())
	readEntered := installTrainEventQueryCancel(t, env.db, "test:118-read-cancel", cancelRead)
	page, err := stream.Read(readCtx, "0", supportTestTime)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Read with caller cancel = (%+v, %v), want context.Canceled", page, err)
	}
	if len(page.Events) != 0 {
		t.Errorf("Read returned %d events after caller cancel, want no page", len(page.Events))
	}
	select {
	case <-readEntered:
	default:
		t.Fatal("Read returned before the first query ran")
	}
	requireNoTrainEventStatementFailedLog(t, capture)

	latestCtx, cancelLatest := context.WithCancel(context.Background())
	latestEntered := installTrainEventQueryCancel(t, env.db, "test:118-latest-cancel", cancelLatest)
	latest, err := stream.Latest(latestCtx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Latest with caller cancel = (%q, %v), want context.Canceled", latest, err)
	}
	if latest != "" {
		t.Errorf("Latest returned %q after caller cancel, want empty", latest)
	}
	select {
	case <-latestEntered:
	default:
		t.Fatal("Latest returned before its query ran")
	}
	requireNoTrainEventStatementFailedLog(t, capture)
}

// TestTrainEventReadsSkipDatabaseWhenContextAlreadyCanceled checks pre-canceled Read and Latest return the context error without issuing any database query or statement failed ERROR.
func TestTrainEventReadsSkipDatabaseWhenContextAlreadyCanceled(t *testing.T) {
	env, capture := newTrainEventCaptureEnv(t)
	seedTrainEvents(t, env, "main", pausedDraft(supportTestTime, "paused"))
	stream := openTrainEventStream(t, env, `{"target":"main"}`)

	var mu sync.Mutex
	queries := 0
	const callbackName = "test:118-count-pre-canceled-queries"
	env.db.Callback().Query().Before("gorm:query").Register(callbackName, func(*gorm.DB) {
		mu.Lock()
		queries++
		mu.Unlock()
	})
	t.Cleanup(func() { env.db.Callback().Query().Remove(callbackName) })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if page, err := stream.Read(ctx, "0", time.Time{}); !errors.Is(err, context.Canceled) || len(page.Events) != 0 {
		t.Fatalf("pre-canceled Read = (%+v, %v), want context.Canceled without events", page, err)
	}
	if latest, err := stream.Latest(ctx); !errors.Is(err, context.Canceled) || latest != "" {
		t.Fatalf("pre-canceled Latest = (%q, %v), want context.Canceled with empty cursor", latest, err)
	}
	mu.Lock()
	gotQueries := queries
	mu.Unlock()
	if gotQueries != 0 {
		t.Errorf("pre-canceled Read and Latest ran %d queries, want none", gotQueries)
	}
	requireNoTrainEventStatementFailedLog(t, capture)
}
