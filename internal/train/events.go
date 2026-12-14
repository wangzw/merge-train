package train

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

const (
	eventsDefaultLimit   = 200
	eventsMaxLimit       = 1000
	eventsMaxWaitSeconds = 30
	eventsPageBudget     = 512 * 1024
)

type eventsParams struct {
	since         int64
	until         int64
	untilProvided bool
	wait          time.Duration
	waitSeconds   int
	limit         int
}

// Events returns the events of a registered target after a cursor with
// optional long polling, bounded by limit and the page byte budget.
func (s *Service) Events(ctx context.Context, in EventsRequest) (EventsResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	actor, perr := s.actorFor(ctx, in.Target, targetExistingOnly)
	if perr != nil {
		return EventsResponse{}, perr
	}

	// Subscribe before the first query so a commit cannot be missed between
	// the read and the wait.
	signal := actor.eventSignal()

	oldest, latest, perr := s.eventsBounds(s.db, in.Target)
	if perr != nil {
		return EventsResponse{}, perr
	}
	params, perr := parseEventsParams(in, latest)
	if perr != nil {
		return EventsResponse{}, perr
	}
	if params.since < oldest {
		return EventsResponse{}, newCursorExpiredProblem(oldest, latest)
	}

	var waitStart time.Time
	startedWait := false
	var timeoutCh <-chan time.Time
	var timedOut bool
	defer func() {
		if !startedWait {
			return
		}
		if meter := metrics.WaitMeterFrom(ctx); meter != nil {
			if waited := s.clock.Now().Sub(waitStart); waited > 0 {
				meter.AddWait(waited)
			}
		}
	}()

	actorStopped := false
	for {
		if err := ctx.Err(); err != nil {
			return EventsResponse{}, err
		}
		var (
			loopLatest  int64
			page        EventsResponse
			loopProblem *problem.Error
		)
		txErr := s.db.Transaction(func(tx *gorm.DB) error {
			oldest, latest, boundsProblem := s.eventsBounds(tx, in.Target)
			if boundsProblem != nil {
				loopProblem = boundsProblem
				return nil
			}
			loopLatest = latest
			if params.since < oldest {
				loopProblem = newCursorExpiredProblem(oldest, latest)
				return nil
			}
			if params.since > latest {
				loopProblem = eventsInvalidSinceProblem(latest)
				return nil
			}
			var pageProblem *problem.Error
			page, pageProblem = s.eventsPage(tx, in.Target, params)
			if pageProblem != nil {
				loopProblem = pageProblem
			}
			return nil
		})
		if txErr != nil {
			return EventsResponse{}, newStoreProblem(s, "reading events", txErr)
		}
		if loopProblem != nil {
			return EventsResponse{}, loopProblem
		}
		if len(page.Events) > 0 || params.waitSeconds == 0 || timedOut ||
			(params.untilProvided && loopLatest >= params.until) {
			return page, nil
		}
		if actorStopped {
			return EventsResponse{}, errActorStopped
		}
		if !startedWait {
			startedWait = true
			waitStart = s.clock.Now()
			timeoutCh = s.clock.After(params.wait)
		}
		select {
		case <-signal:
			if s.clock.Now().Sub(waitStart) >= params.wait {
				timedOut = true
			}
			signal = actor.eventSignal()
		case <-timeoutCh:
			timedOut = true
		case <-ctx.Done():
			return EventsResponse{}, ctx.Err()
		case <-actor.done:
			actorStopped = true
		}
	}
}

func parseEventsParams(in EventsRequest, latest int64) (eventsParams, *problem.Error) {
	params := eventsParams{limit: eventsDefaultLimit}
	if in.Since == "" {
		params.since = latest
	} else {
		since, err := strconv.ParseInt(in.Since, 10, 64)
		if err != nil {
			return eventsParams{}, newInvalidRequestProblem("since must be an integer cursor", problem.Extensions{
				"latest_cursor": latest,
			})
		}
		if since < 0 || since > latest {
			return eventsParams{}, eventsInvalidSinceProblem(latest)
		}
		params.since = since
	}
	if in.Wait != "" {
		seconds, err := strconv.Atoi(in.Wait)
		if err != nil || seconds < 0 || seconds > eventsMaxWaitSeconds {
			return eventsParams{}, newInvalidRequestProblem("wait must be an integer between 0 and 30 seconds", nil)
		}
		params.waitSeconds = seconds
		params.wait = time.Duration(seconds) * time.Second
	}
	if in.Limit != "" {
		limit, err := strconv.Atoi(in.Limit)
		if err != nil || limit < 1 || limit > eventsMaxLimit {
			return eventsParams{}, newInvalidRequestProblem("limit must be an integer between 1 and 1000", nil)
		}
		params.limit = limit
	}
	if in.Until != "" {
		until, err := strconv.ParseInt(in.Until, 10, 64)
		if err != nil || until < 0 {
			return eventsParams{}, newInvalidRequestProblem("until must be a non-negative integer cursor", nil)
		}
		params.until = until
		params.untilProvided = true
	}
	return params, nil
}

func eventsInvalidSinceProblem(latest int64) *problem.Error {
	return newInvalidRequestProblem("since is outside the cursor range", problem.Extensions{
		"latest_cursor": latest,
	})
}

func (s *Service) eventsBounds(db *gorm.DB, target string) (oldest, latest int64, perr *problem.Error) {
	repo := s.repoKey()
	row, found, err := s.store.targetByKey(db, repo, target)
	if err != nil {
		return 0, 0, newStoreProblem(s, "loading target", err)
	}
	if !found || row.InvalidAt != nil {
		return 0, 0, newNotFoundProblem("target not found", "target is not registered or is invalid")
	}
	oldest, latest, err = s.store.eventBounds(db, repo, target)
	if err != nil {
		return 0, 0, newStoreProblem(s, "reading event bounds", err)
	}
	return oldest, latest, nil
}

func (s *Service) eventsPage(db *gorm.DB, target string, params eventsParams) (EventsResponse, *problem.Error) {
	empty := EventsResponse{Events: []Event{}, NextCursor: params.since, HasMore: false}
	var fetched []Event
	if !params.untilProvided || params.until > 0 {
		until := int64(0)
		if params.untilProvided {
			until = params.until
		}
		events, err := s.store.eventsAfter(db, s.repoKey(), target, params.since, until, params.limit+1)
		if err != nil {
			return empty, newStoreProblem(s, "reading events", err)
		}
		fetched = events
	}
	if len(fetched) == 0 {
		return empty, nil
	}

	returned := make([]Event, 0, len(fetched))
	used := 0
	for _, event := range fetched {
		if len(returned) >= params.limit {
			break
		}
		raw, err := json.Marshal(event)
		if err != nil {
			return empty, newStoreProblem(s, "encoding event", err)
		}
		cost := len(raw)
		if len(returned) > 0 {
			cost++
		}
		if len(returned) > 0 && used+cost > eventsPageBudget {
			break
		}
		returned = append(returned, event)
		used += cost
	}
	next := params.since
	if len(returned) > 0 {
		next = returned[len(returned)-1].ID
	}
	return EventsResponse{
		Events:     returned,
		NextCursor: next,
		HasMore:    len(returned) < len(fetched),
	}, nil
}
