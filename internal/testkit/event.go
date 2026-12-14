package testkit

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

const eventTailLimit = 20

func queryEventTail(ctx context.Context, db *sql.DB, limit int) ([]Event, []json.RawMessage, error) {
	if limit <= 0 {
		limit = eventTailLimit
	}
	rows, err := db.QueryContext(ctx,
		"SELECT id, type, at, target, payload FROM events ORDER BY id DESC LIMIT ?", limit)
	if err != nil {
		return nil, nil, fmt.Errorf("testkit: reading event tail: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var events []Event
	var rawEvents []json.RawMessage
	for rows.Next() {
		var (
			id      int64
			typ     string
			atRaw   any
			target  string
			payload []byte
		)
		if err := rows.Scan(&id, &typ, &atRaw, &target, &payload); err != nil {
			return nil, nil, fmt.Errorf("testkit: scanning event tail: %w", err)
		}
		at, err := parseDatabaseTime(atRaw)
		if err != nil {
			return nil, nil, fmt.Errorf("testkit: decoding event %d time: %w", id, err)
		}
		raw, event, err := eventFromStoredRow(id, typ, at, target, payload)
		if err != nil {
			return nil, nil, fmt.Errorf("testkit: decoding event %d: %w", id, err)
		}
		events = append(events, event)
		rawEvents = append(rawEvents, raw)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("testkit: reading event tail: %w", err)
	}
	for i, j := 0, len(events)-1; i < j; i, j = i+1, j-1 {
		events[i], events[j] = events[j], events[i]
		rawEvents[i], rawEvents[j] = rawEvents[j], rawEvents[i]
	}
	return events, rawEvents, nil
}

func eventFromStoredRow(id int64, typ string, at time.Time, target string, payload []byte) (json.RawMessage, Event, error) {
	fields := map[string]any{}
	if trimmed := bytes.TrimSpace(payload); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		decoder := json.NewDecoder(bytes.NewReader(trimmed))
		decoder.UseNumber()
		if err := decoder.Decode(&fields); err != nil {
			return nil, Event{}, err
		}
	}
	envelope := make(map[string]any, len(fields)+5)
	for key, value := range fields {
		envelope[key] = value
	}
	envelope["id"] = id
	envelope["type"] = typ
	envelope["at"] = at.UTC().Format(time.RFC3339Nano)
	envelope["target"] = target
	if _, present := envelope["schema_version"]; !present {
		envelope["schema_version"] = 0
	}
	raw, err := json.Marshal(envelope)
	if err != nil {
		return nil, Event{}, err
	}
	var event Event
	if err := json.Unmarshal(raw, &event); err != nil {
		return nil, Event{}, err
	}
	return raw, event, nil
}

func parseDatabaseTime(raw any) (time.Time, error) {
	switch value := raw.(type) {
	case time.Time:
		return value.UTC(), nil
	case string:
		return parseDatabaseTimeText(value)
	case []byte:
		return parseDatabaseTimeText(string(value))
	case nil:
		return time.Time{}, nil
	default:
		return time.Time{}, fmt.Errorf("unsupported time value %T", raw)
	}
}

func parseDatabaseTimeText(text string) (time.Time, error) {
	text = string(bytes.TrimSpace([]byte(text)))
	if text == "" {
		return time.Time{}, nil
	}
	layouts := []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, text); err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized timestamp %q", text)
}

func (h *Harness) readEventTail(ctx context.Context, limit int) ([]Event, []json.RawMessage, error) {
	var events []Event
	var raw []json.RawMessage
	err := withReadOnlySQLite(h.stateDB, func(db *sql.DB) error {
		var queryErr error
		events, raw, queryErr = queryEventTail(ctx, db, limit)
		return queryErr
	})
	return events, raw, err
}
