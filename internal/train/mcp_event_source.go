package train

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/mcp/events"
)

const trainEventPageScanLimit = 200

func trainEventRegistryMissing(registry events.Registry) bool {
	if registry == nil {
		return true
	}
	value := reflect.ValueOf(registry)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	}
	return false
}

type trainEventSource struct {
	svc *Service
}

var _ events.Source = (*trainEventSource)(nil)

// Open validates the subscription arguments and binds the target actor without
// touching GitHub.
func (s *trainEventSource) Open(ctx context.Context, _ events.Caller, arguments json.RawMessage) (events.Stream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(arguments, &fields); err != nil || fields == nil {
		return nil, fmt.Errorf("%w: arguments must be a JSON object", events.ErrInvalidArguments)
	}
	for name := range fields {
		if name != "target" && name != "segment_id" && name != "types" {
			return nil, fmt.Errorf("%w: %q is not an argument of this event", events.ErrInvalidArguments, name)
		}
	}

	rawTarget, ok := fields["target"]
	if !ok {
		return nil, fmt.Errorf("%w: target is required", events.ErrInvalidArguments)
	}
	var targetPtr *string
	if err := json.Unmarshal(rawTarget, &targetPtr); err != nil || targetPtr == nil {
		return nil, fmt.Errorf("%w: target must be a string", events.ErrInvalidArguments)
	}
	targetPath := *targetPtr
	if targetPath == "" || targetPath == "." || targetPath == ".." || strings.Contains(targetPath, "/") {
		return nil, fmt.Errorf("%w: target %q is not a valid path value", events.ErrInvalidArguments, targetPath)
	}
	target := strings.ReplaceAll(targetPath, "~", "/")
	if !s.svc.cfg.allowsTarget(target) {
		return nil, fmt.Errorf("%w: target %q is not allowed", events.ErrInvalidArguments, target)
	}

	var segment *int64
	if raw, ok := fields["segment_id"]; ok {
		var segmentPtr *int64
		if err := json.Unmarshal(raw, &segmentPtr); err != nil || segmentPtr == nil || *segmentPtr < 1 {
			return nil, fmt.Errorf("%w: segment_id must be an integer of at least 1", events.ErrInvalidArguments)
		}
		segment = segmentPtr
	}

	var typeSet map[string]struct{}
	if raw, ok := fields["types"]; ok {
		var list []string
		if err := json.Unmarshal(raw, &list); err != nil || list == nil || len(list) == 0 {
			return nil, fmt.Errorf("%w: types must be a non-empty array of event type names", events.ErrInvalidArguments)
		}
		typeSet = make(map[string]struct{}, len(list))
		for _, name := range list {
			if !documentedEventType(name) {
				return nil, fmt.Errorf("%w: %q is not an event type", events.ErrInvalidArguments, name)
			}
			if _, duplicate := typeSet[name]; duplicate {
				return nil, fmt.Errorf("%w: types contains %q more than once", events.ErrInvalidArguments, name)
			}
			typeSet[name] = struct{}{}
		}
	}

	actor, perr := s.svc.actorFor(ctx, target, targetExistingOnly)
	if perr != nil {
		switch perr.Status {
		case http.StatusNotFound:
			return nil, fmt.Errorf("%w: target %q is not registered or is invalid", events.ErrEnded, target)
		case http.StatusBadRequest:
			return nil, fmt.Errorf("%w: %s", events.ErrInvalidArguments, perr.Detail)
		default:
			return nil, fmt.Errorf("train: opening subscription for %q: %w", target, perr)
		}
	}
	return &trainEventStream{
		source:  s,
		target:  target,
		actor:   actor,
		segment: segment,
		types:   typeSet,
	}, nil
}

type trainEventStream struct {
	source   *trainEventSource
	target   string
	actor    *targetActor
	segment  *int64
	types    map[string]struct{}
	ending   bool
	endingAt int64
}

var _ events.Stream = (*trainEventStream)(nil)

func (st *trainEventStream) Latest(ctx context.Context) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var latest int64
	svc := st.source.svc
	// Finish the read before honoring caller cancellation; an interrupted SELECT is logged as an ERROR.
	queryCtx := context.WithoutCancel(ctx)
	err := svc.db.WithContext(queryCtx).Transaction(func(tx *gorm.DB) error {
		row, found, err := svc.store.targetByKey(tx, svc.repoKey(), st.target)
		if err != nil {
			return err
		}
		if found {
			latest = row.LastCursor
		}
		return nil
	}, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", fmt.Errorf("train: reading subscription cursor: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return strconv.FormatInt(latest, 10), nil
}

func (st *trainEventStream) Read(ctx context.Context, after string, notBefore time.Time) (events.Page, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return events.Page{}, err
	}
	svc := st.source.svc
	repo := svc.repoKey()
	var page events.Page
	observedEnding := false
	observedLimit := int64(0)
	queryCtx := context.WithoutCancel(ctx)
	err := svc.db.WithContext(queryCtx).Transaction(func(tx *gorm.DB) error {
		row, found, err := svc.store.targetByKey(tx, repo, st.target)
		if err != nil {
			return err
		}
		var oldest, latest int64
		if found {
			oldest = row.CleanedEventID
			latest = row.LastCursor
			observedEnding = row.InvalidAt != nil
		} else {
			observedEnding = true
		}
		actorStopping := st.actor == nil || st.actor.isStopping()
		if actorStopping {
			observedEnding = true
		}

		limit := int64(0)
		bounded := false
		if st.ending {
			limit = st.endingAt
			bounded = true
		} else if observedEnding {
			if actorStopping && st.actor != nil {
				stopCursor, ok := st.actor.finalCursor()
				if !ok {
					st.actor.captureFinalCursor()
					stopCursor, _ = st.actor.finalCursor()
				}
				limit = stopCursor
			} else {
				limit = latest
			}
			observedLimit = limit
			bounded = true
		}

		var floor int64
		if !notBefore.IsZero() {
			query := tx.Table("events").
				Select("MAX(id)").
				Where("repo = ? AND target = ? AND at < ?", repo, st.target, notBefore.UTC())
			if bounded {
				query = query.Where("id <= ?", limit)
			}
			var maximum sql.NullInt64
			if err := query.Row().Scan(&maximum); err != nil {
				return err
			}
			if maximum.Valid {
				floor = maximum.Int64
			}
		}

		rangeOldest, rangeLatest := oldest, latest
		if bounded {
			if limit < rangeOldest {
				rangeOldest = limit
			}
			if limit > rangeLatest {
				rangeLatest = limit
			}
		}
		position, wellFormed := parseTrainEventCursor(after)
		if bounded && wellFormed && position > limit {
			page = events.Page{Cursor: strconv.FormatInt(limit, 10), Truncated: true, Events: []events.Event{}}
			return nil
		}
		if !wellFormed || position < rangeOldest || position > rangeLatest {
			page = events.Page{Cursor: strconv.FormatInt(max(rangeOldest, floor), 10), Truncated: true, Events: []events.Event{}}
			return nil
		}
		if floor > position {
			page = events.Page{Cursor: strconv.FormatInt(floor, 10), Truncated: true, Events: []events.Event{}}
			return nil
		}
		if bounded && position >= limit {
			page = events.Page{Cursor: after, Events: []events.Event{}}
			return nil
		}

		var until int64
		if bounded {
			until = limit
		}
		fetched, err := svc.store.eventsAfter(tx, repo, st.target, position, until, trainEventPageScanLimit+1)
		if err != nil {
			return err
		}
		more := len(fetched) > trainEventPageScanLimit
		if more {
			fetched = fetched[:trainEventPageScanLimit]
		}
		returned := make([]events.Event, 0)
		used := 0
		checked := position
		for _, event := range fetched {
			if !st.matches(event) {
				checked = event.ID
				continue
			}
			payload, err := trainEventPayload(event)
			if err != nil {
				return err
			}
			cost := len(payload)
			if len(returned) > 0 {
				cost++
			}
			if len(returned) > 0 && used+cost > eventsPageBudget {
				more = true
				break
			}
			id := strconv.FormatInt(event.ID, 10)
			returned = append(returned, events.Event{
				ID:      id,
				Cursor:  id,
				Time:    event.At.UTC(),
				Payload: payload,
			})
			used += cost
			checked = event.ID
		}
		page = events.Page{
			Events: returned,
			Cursor: strconv.FormatInt(checked, 10),
			More:   more,
		}
		return nil
	}, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return events.Page{}, fmt.Errorf("train: reading subscription events: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return events.Page{}, err
	}
	if observedEnding && !st.ending {
		st.ending = true
		st.endingAt = observedLimit
		if st.actor != nil {
			st.actor.wakeEvents()
		}
	}
	if st.ending && !page.Truncated && !page.More && len(page.Events) == 0 {
		return events.Page{}, fmt.Errorf("%w: target %q has ended", events.ErrEnded, st.target)
	}
	return page, nil
}

func (st *trainEventStream) matches(event Event) bool {
	if st.types != nil {
		if _, ok := st.types[event.Type]; !ok {
			return false
		}
	}
	if st.segment != nil && event.SegmentID != *st.segment {
		return false
	}
	return true
}

func parseTrainEventCursor(text string) (int64, bool) {
	if text == "0" {
		return 0, true
	}
	if text == "" || text[0] < '1' || text[0] > '9' {
		return 0, false
	}
	for i := 1; i < len(text); i++ {
		if text[i] < '0' || text[i] > '9' {
			return 0, false
		}
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, false
	}
	return value, true
}

var closedTrainEventSignal = func() <-chan struct{} {
	closed := make(chan struct{})
	close(closed)
	return closed
}()

func (st *trainEventStream) Changed() <-chan struct{} {
	if st.ending || st.actor == nil {
		return closedTrainEventSignal
	}
	return st.actor.eventSignal()
}

func (st *trainEventStream) Close() {}
