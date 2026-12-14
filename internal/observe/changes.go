package observe

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	nethttp "net/http"
	"slices"
	"strconv"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

const (
	observeChangesSchema         = "merge-train.observe.changes/v1"
	observeEventSchemaVersionKey = "merge-train.observe.event/v"
)

type changesService struct {
	train    trainReader
	logger   *slog.Logger
	counters counterRecorder
	pageSize int
	now      func() time.Time
}

func newChangesService(train trainReader, logger *slog.Logger, counters counterRecorder, pageSize int, nowFunc ...func() time.Time) *changesService {
	now := time.Now
	if len(nowFunc) > 0 && nowFunc[0] != nil {
		now = nowFunc[0]
	}
	return &changesService{
		train:    train,
		logger:   logger,
		counters: counters,
		pageSize: pageSize,
		now:      now,
	}
}

func (s *changesService) handleChanges(ctx context.Context, in ChangesRequest, _ *speedhttp.Meta) (speedhttp.Reply, error) {
	if perr := negotiateObserveAccept(in.Accept); perr != nil {
		return nil, perr
	}
	target := decodeTargetPath(in.Target)
	status, perr, err := s.train.Status(ctx, target)
	if perr != nil {
		return nil, perr
	}
	if err != nil {
		if callerCanceled(ctx, err) {
			return canceledChangesReply(canceledCursor(in)), nil
		}
		return nil, s.mapReadError(ctx, target, err)
	}

	baseCursor, cursorProvided, perr := parseCursor(in.Cursor, status.Cursor)
	if perr != nil {
		return nil, perr
	}
	wait, perr := parseWait(in.Wait)
	if perr != nil {
		return nil, perr
	}
	if !cursorProvided {
		page := ChangePage{
			Schema:          observeChangesSchema,
			Cursor:          Cursor(status.Cursor),
			NextCursor:      Cursor(status.Cursor),
			SupportedSchema: observeEventSchema,
			Events:          []Change{},
		}
		return withObserveCursor(speedhttp.JSONReply(nethttp.StatusOK, page), status.Cursor), nil
	}

	started := s.now()
	trainPage, perr, err := s.train.Events(ctx, target, baseCursor, wait, s.pageSize)
	waited := s.now().Sub(started)
	if waited < 0 {
		waited = 0
	}
	if wait > 0 {
		if meter := metrics.WaitMeterFrom(ctx); meter != nil {
			meter.AddWait(waited)
		}
	}
	if perr != nil {
		return nil, perr
	}
	if err != nil {
		if callerCanceled(ctx, err) {
			return canceledChangesReply(baseCursor), nil
		}
		return nil, s.mapReadError(ctx, target, err)
	}
	if callerCanceled(ctx, nil) {
		return canceledChangesReply(baseCursor), nil
	}

	page, delivered, incompatible, err := s.projectEvents(ctx, target, baseCursor, trainPage)
	if err != nil {
		if callerCanceled(ctx, err) {
			return canceledChangesReply(baseCursor), nil
		}
		return nil, err
	}
	if s.counters != nil {
		for _, eventType := range delivered {
			s.counters.addDelivered(eventType)
		}
		if incompatible != nil {
			s.counters.addIncompatible(target, incompatible.eventType)
		}
	}
	if incompatible != nil {
		s.logSchemaIncompatible(ctx, target, incompatible.eventType, page.EventSchema, baseCursor)
	}
	return withObserveCursor(speedhttp.JSONReply(nethttp.StatusOK, page), int64(page.NextCursor)), nil
}

func parseCursor(raw string, latest int64) (int64, bool, *problem.Error) {
	if raw == "" {
		return latest, false, nil
	}
	cursor, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || cursor < 0 {
		return 0, true, errInvalidRequest("cursor must be a non-negative integer", problem.Extensions{
			"field":   "cursor",
			"allowed": "non-negative integer",
		})
	}
	if cursor > latest {
		return 0, true, errInvalidRequest("cursor is greater than the latest cursor", problem.Extensions{
			"latest_cursor": latest,
		})
	}
	return cursor, true, nil
}

func parseWait(raw string) (int, *problem.Error) {
	if raw == "" {
		return 0, nil
	}
	wait, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || wait < 0 || wait > 30 {
		return 0, errInvalidRequest("wait must be an integer from 0 to 30", problem.Extensions{
			"field":   "wait",
			"allowed": "0 to 30",
		})
	}
	return int(wait), nil
}

func callerCanceled(ctx context.Context, err error) bool {
	if errors.Is(err, context.Canceled) {
		return true
	}
	return ctx != nil && ctx.Err() != nil
}

func canceledCursor(in ChangesRequest) int64 {
	if in.Cursor == "" {
		return 0
	}
	cursor, err := strconv.ParseInt(in.Cursor, 10, 64)
	if err != nil || cursor < 0 {
		return 0
	}
	return cursor
}

func canceledChangesReply(cursor int64) speedhttp.Reply {
	page := ChangePage{
		Schema:          observeChangesSchema,
		Cursor:          Cursor(cursor),
		NextCursor:      Cursor(cursor),
		SupportedSchema: observeEventSchema,
		Events:          []Change{},
	}
	return withObserveCursor(speedhttp.JSONReply(nethttp.StatusOK, page), cursor)
}

func (s *changesService) mapReadError(ctx context.Context, target string, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	s.logReadFailure(ctx, target, err)
	if errors.Is(err, errInvalidTrainEndpoint) {
		return errRuntimeConfig(runtimeConfigDetail("", err))
	}
	return errDependencyUnavailable("the train dependency is unavailable", nil)
}

func (s *changesService) logReadFailure(ctx context.Context, target string, err error) {
	if err == nil {
		return
	}
	requestLogger(ctx, s.logger).Error("observe.train_read_failed",
		"operation", "observe.changes",
		"target", target,
		"cause", causeText(err),
	)
}

func (s *changesService) logSchemaIncompatible(ctx context.Context, target, eventType string, eventSchema *string, cursor int64) {
	schema := ""
	if eventSchema != nil {
		schema = *eventSchema
	}
	requestLogger(ctx, s.logger).Warn("observe.schema_incompatible",
		"target", target,
		"event_type", eventType,
		"event_schema", schema,
		"cursor", cursor,
	)
}

type changesRawEvent struct {
	fields      map[string]any
	cursor      int64
	eventType   string
	schemaOK    bool
	schemaMajor int64
}

type incompatibleEvent struct {
	eventType string
}

func (s *changesService) projectEvents(ctx context.Context, target string, baseCursor int64, trainPage trainEvents) (ChangePage, []string, *incompatibleEvent, error) {
	rows := make([]changesRawEvent, 0, len(trainPage.Events))
	for index, raw := range trainPage.Events {
		row, err := decodeChangesRawEvent(raw)
		if err != nil {
			return ChangePage{}, nil, nil, s.mapReadError(ctx, target, fmt.Errorf("observe: decode event %d: %w", index, err))
		}
		rows = append(rows, row)
	}
	slices.SortStableFunc(rows, func(a, b changesRawEvent) int {
		return cmp.Compare(a.cursor, b.cursor)
	})

	page := ChangePage{
		Schema:          observeChangesSchema,
		Cursor:          Cursor(baseCursor),
		NextCursor:      Cursor(baseCursor),
		SupportedSchema: observeEventSchema,
		Events:          []Change{},
	}
	delivered := make([]string, 0, len(rows))
	var incompatible *incompatibleEvent
	truncated := false

	for index := range rows {
		if len(page.Events) >= s.pageSize {
			truncated = true
			break
		}
		row := rows[index]
		if !row.schemaOK || row.schemaMajor != 1 {
			id := row.cursor
			page.UnsupportedEventID = &id
			page.EventSchema = row.eventSchema()
			page.HasMore = true
			incompatible = &incompatibleEvent{eventType: row.eventType}
			break
		}
		change, err := row.change(target)
		if err != nil {
			return ChangePage{}, nil, nil, s.mapReadError(ctx, target, fmt.Errorf("observe: decode event %d: %w", row.cursor, err))
		}
		page.Events = append(page.Events, change)
		page.NextCursor = change.Cursor
		delivered = append(delivered, change.Type)
	}
	if incompatible == nil && (truncated || trainPage.HasMore) {
		page.HasMore = true
	}
	return page, delivered, incompatible, nil
}

func decodeChangesRawEvent(raw json.RawMessage) (changesRawEvent, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var fields map[string]any
	if err := decoder.Decode(&fields); err != nil {
		return changesRawEvent{}, err
	}
	if fields == nil {
		return changesRawEvent{}, errors.New("event is not an object")
	}
	idRaw, ok := fields["id"]
	if !ok || idRaw == nil {
		return changesRawEvent{}, errors.New("event has no id")
	}
	cursor, ok := integerValue(idRaw)
	if !ok {
		return changesRawEvent{}, errors.New("event id is not an integer")
	}
	var eventType string
	if rawType, ok := fields["type"]; ok && rawType != nil {
		value, ok := rawType.(string)
		if !ok {
			return changesRawEvent{}, errors.New("event type is not a string")
		}
		eventType = value
	}
	schemaOK, schemaMajor := parseSchemaVersion(fields)
	return changesRawEvent{
		fields:      fields,
		cursor:      cursor,
		eventType:   eventType,
		schemaOK:    schemaOK,
		schemaMajor: schemaMajor,
	}, nil
}

func parseSchemaVersion(fields map[string]any) (bool, int64) {
	raw, present := fields["schema_version"]
	if !present {
		return true, 1
	}
	version, ok := integerValue(raw)
	if !ok || version <= 0 {
		return false, 0
	}
	return true, version
}

func integerValue(value any) (int64, bool) {
	switch typed := value.(type) {
	case json.Number:
		text := typed.String()
		if parsed, err := strconv.ParseInt(text, 10, 64); err == nil {
			return parsed, true
		}
		parsed, err := strconv.ParseFloat(text, 64)
		if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) ||
			parsed != math.Trunc(parsed) || parsed >= float64(1<<63) || parsed < float64(-(1<<63)) {
			return 0, false
		}
		return int64(parsed), true
	case int:
		return int64(typed), true
	case int64:
		return typed, true
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) ||
			typed != math.Trunc(typed) || typed >= float64(1<<63) || typed < float64(-(1<<63)) {
			return 0, false
		}
		return int64(typed), true
	default:
		return 0, false
	}
}

func (e changesRawEvent) eventSchema() *string {
	if !e.schemaOK || e.schemaMajor <= 1 {
		return nil
	}
	schema := observeEventSchemaVersionKey + strconv.FormatInt(e.schemaMajor, 10)
	return &schema
}

func (e changesRawEvent) change(target string) (Change, error) {
	at, err := eventTime(e.fields)
	if err != nil {
		return Change{}, err
	}
	segmentID, err := eventSegmentID(e.fields)
	if err != nil {
		return Change{}, err
	}
	payload := make(map[string]any, len(e.fields))
	for key, value := range e.fields {
		switch key {
		case "id", "type", "at", "segment_id", "target":
			continue
		default:
			payload[key] = value
		}
	}
	payload["schema_version"] = 1
	return Change{
		Cursor:    Cursor(e.cursor),
		Schema:    observeEventSchema,
		Type:      e.eventType,
		At:        at,
		Target:    target,
		SegmentID: segmentID,
		Known:     isKnownEventType(e.eventType),
		Payload:   payload,
	}, nil
}

func eventTime(fields map[string]any) (time.Time, error) {
	raw, ok := fields["at"]
	if !ok || raw == nil {
		return time.Time{}, nil
	}
	text, ok := raw.(string)
	if !ok {
		return time.Time{}, errors.New("event at is not a string")
	}
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return time.Time{}, fmt.Errorf("event at: %w", err)
	}
	return parsed, nil
}

func eventSegmentID(fields map[string]any) (*int64, error) {
	raw, ok := fields["segment_id"]
	if !ok || raw == nil {
		return nil, nil
	}
	id, ok := integerValue(raw)
	if !ok {
		return nil, errors.New("event segment_id is not an integer")
	}
	return &id, nil
}

func isKnownEventType(eventType string) bool {
	switch eventType {
	case "segment_accepted", "segment_retry_requested", "run_started", "run_finished",
		"segment_failed", "segment_passed", "segment_voided", "segment_landed",
		"target_breakage_opened", "target_breakage_closed", "target_paused",
		"target_resumed", "target_changed_externally", "target_missing":
		return true
	default:
		return false
	}
}
