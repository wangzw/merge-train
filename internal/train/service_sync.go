package train

import (
	"context"
	"errors"
	"time"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

var (
	errSyncAbandoned = errors.New("train: sync request abandoned")
	errSyncTimeout   = errors.New("train: sync request timed out")
	errSyncDeadline  = errors.New("train: sync deadline has passed")
)

func syncAbandoned(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	cause := context.Cause(ctx)
	return errors.Is(cause, errSyncAbandoned) || errors.Is(cause, errSyncTimeout)
}

func serviceStoppingContext(ctx context.Context) bool {
	return ctx != nil && errors.Is(context.Cause(ctx), errServiceStopping)
}

func (s *Service) syncStopping(ctx context.Context) bool {
	return serviceStoppingContext(ctx) || s.isStopping()
}

type syncDeadlineKey struct{}

func withSyncDeadline(ctx context.Context, deadline time.Time) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, syncDeadlineKey{}, deadline)
}

func tickDeadlineFromContext(ctx context.Context) (time.Time, bool) {
	if ctx == nil {
		return time.Time{}, false
	}
	deadline, ok := ctx.Value(syncDeadlineKey{}).(time.Time)
	if !ok || deadline.IsZero() {
		return time.Time{}, false
	}
	return deadline, true
}

// Sync runs one reconciliation tick for an existing target and waits up to 30
// seconds for it to finish, returning the latest event cursor and observed
// time. When a tick already holds the target work lock, Sync waits for it and
// then runs another complete round, both within the 30 seconds. A timeout
// answer means only that no result was ready; a tick that has started keeps
// running in the background and may have written partial results. Disallowed
// targets return invalid-request, unregistered targets and missing branches
// return not-found, an unfinished tick returns timeout, and GitHub or landing
// failures map to problem errors. It writes no audit event.
func (s *Service) Sync(ctx context.Context, in SyncRequest) (SyncResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return SyncResponse{}, newInternalProblem(nil, errors.New("train: service is nil"))
	}
	if perr := syncValidateTarget(s, in.Target); perr != nil {
		return SyncResponse{}, perr
	}
	if err := ctx.Err(); err != nil {
		return SyncResponse{}, contextProblem(s, err)
	}
	if s.store == nil || s.db == nil {
		return SyncResponse{}, newInternalProblem(s, errors.New("train: database is not configured"))
	}
	_, found, err := s.store.targetByKey(s.db, s.repoKey(), in.Target)
	if err != nil {
		return SyncResponse{}, newStoreProblem(s, "loading target", err)
	}
	if !found {
		return SyncResponse{}, newNotFoundProblem("target not found", "target is not registered")
	}

	deadline := s.clockNow().Add(syncTimeout)
	timeout := s.clock.After(syncTimeout)
	workCtx, cancelWork := context.WithCancelCause(context.WithoutCancel(ctx))
	workCtx = withSyncDeadline(workCtx, deadline)
	svcCtx := s.workContext()
	if svcCtx != nil {
		if svcCtx.Err() != nil {
			cancelWork(errServiceStopping)
		} else if stop := context.AfterFunc(svcCtx, func() { cancelWork(errServiceStopping) }); stop != nil {
			defer stop()
		}
	}
	timerDone := make(chan struct{})
	stopTimer := make(chan struct{})
	go func() {
		defer close(timerDone)
		select {
		case <-timeout:
			cancelWork(errSyncTimeout)
		case <-stopTimer:
		}
	}()
	doneWork := s.trackSyncWork()
	done := make(chan syncWorkResult, 1)
	go func() {
		defer doneWork()
		response, err := s.syncTarget(workCtx, in.Target)
		done <- syncWorkResult{response: response, err: err}
	}()
	defer func() {
		close(stopTimer)
		<-timerDone
		cancelWork(errSyncAbandoned)
	}()

	return s.awaitSyncResult(ctx, workCtx, done, cancelWork)
}

type syncWorkResult struct {
	response SyncResponse
	err      error
}

func (s *Service) awaitSyncResult(ctx context.Context, workCtx context.Context, done <-chan syncWorkResult, cancelWork context.CancelCauseFunc) (SyncResponse, error) {
	select {
	case result := <-done:
		return s.finishSyncWork(workCtx, result)
	case <-workCtx.Done():
		if result, ok := syncDoneResult(done); ok {
			return s.finishSyncWork(workCtx, result)
		}
		cause := context.Cause(workCtx)
		switch {
		case errors.Is(cause, errServiceStopping):
			if s.logger != nil {
				s.logger.Info("train sync interrupted by service stop")
			}
			return SyncResponse{}, baseServerProblem()
		case errors.Is(cause, errSyncTimeout):
			return s.syncTimeoutResult()
		default:
			return SyncResponse{}, baseServerProblem()
		}
	case <-ctx.Done():
		if result, ok := syncDoneResult(done); ok {
			return s.finishSyncWork(workCtx, result)
		}
		if errors.Is(context.Cause(workCtx), errSyncTimeout) {
			return s.syncTimeoutResult()
		}
		if s.syncStopping(workCtx) {
			if s.logger != nil {
				s.logger.Info("train sync interrupted by service stop")
			}
			return SyncResponse{}, baseServerProblem()
		}
		cancelWork(errSyncAbandoned)
		return SyncResponse{}, contextProblem(s, ctx.Err())
	}
}

func syncDoneResult(done <-chan syncWorkResult) (syncWorkResult, bool) {
	select {
	case result := <-done:
		return result, true
	default:
		return syncWorkResult{}, false
	}
}

func (s *Service) finishSyncWork(workCtx context.Context, result syncWorkResult) (SyncResponse, error) {
	if s.syncStopping(workCtx) || errors.Is(result.err, errServiceStopping) {
		if s.logger != nil {
			s.logger.Info("train sync interrupted by service stop")
		}
		return SyncResponse{}, baseServerProblem()
	}
	if syncResultTimedOut(workCtx, result.err) {
		return s.syncTimeoutResult()
	}
	if errors.Is(result.err, errSyncAbandoned) {
		return SyncResponse{}, baseServerProblem()
	}
	return result.response, result.err
}

func syncResultTimedOut(workCtx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errSyncDeadline) {
		return true
	}
	if !errors.Is(context.Cause(workCtx), errSyncTimeout) {
		return false
	}
	return errors.Is(err, errSyncTimeout) || isContextError(err)
}

func syncAbandonedCause(ctx context.Context) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return errSyncAbandoned
}

func (s *Service) syncTimeoutResult() (SyncResponse, error) {
	if s != nil && s.logger != nil {
		s.logger.Error("train request context ended", "error", context.DeadlineExceeded)
	}
	return SyncResponse{}, newSyncTimeoutProblem()
}

func (s *Service) syncTarget(ctx context.Context, target string) (SyncResponse, error) {
	if s.syncStopping(ctx) {
		return SyncResponse{}, errServiceStopping
	}
	row, found, err := s.store.targetByKey(s.db, s.repoKey(), target)
	if err != nil {
		return SyncResponse{}, newStoreProblem(s, "loading target", err)
	}
	if s.syncStopping(ctx) {
		return SyncResponse{}, errServiceStopping
	}
	if !found {
		return SyncResponse{}, newNotFoundProblem("target not found", "target is not registered")
	}
	var actor *targetActor
	if row.InvalidAt != nil {
		var perr *problem.Error
		actor, perr = s.actorFor(ctx, target, targetAutoRegister)
		if perr != nil {
			if s.syncStopping(ctx) {
				return SyncResponse{}, errServiceStopping
			}
			if syncAbandoned(ctx) && perr.Type == "" {
				return SyncResponse{}, syncAbandonedCause(ctx)
			}
			return SyncResponse{}, perr
		}
	} else {
		actor, err = s.ensureActor(target)
		if err != nil {
			if s.syncStopping(ctx) {
				return SyncResponse{}, errServiceStopping
			}
			return SyncResponse{}, syncTargetProblem(s, ctx, err)
		}
	}

	err = actor.runTick(ctx)
	if errors.Is(err, errSyncDeadline) {
		return SyncResponse{}, errSyncDeadline
	}
	if s.syncStopping(ctx) || errors.Is(err, errServiceStopping) {
		return SyncResponse{}, errServiceStopping
	}
	if errors.Is(err, errActorStopped) {
		if s.store == nil || s.db == nil {
			return SyncResponse{}, syncTargetProblem(s, ctx, err)
		}
		cur, curFound, loadErr := s.store.targetByKey(s.db, s.repoKey(), target)
		if loadErr != nil {
			return SyncResponse{}, newStoreProblem(s, "loading target", loadErr)
		}
		if s.syncStopping(ctx) {
			return SyncResponse{}, errServiceStopping
		}
		if !curFound || cur.InvalidAt != nil {
			return SyncResponse{}, newNotFoundProblem("target not found", "target branch does not exist")
		}
		actor, err = s.ensureActor(target)
		if err != nil {
			if s.syncStopping(ctx) {
				return SyncResponse{}, errServiceStopping
			}
			return SyncResponse{}, syncTargetProblem(s, ctx, err)
		}
		err = actor.runTick(ctx)
		if errors.Is(err, errSyncDeadline) {
			return SyncResponse{}, errSyncDeadline
		}
		if s.syncStopping(ctx) || errors.Is(err, errServiceStopping) {
			return SyncResponse{}, errServiceStopping
		}
	}
	if err != nil {
		if syncAbandoned(ctx) && isContextError(err) {
			return SyncResponse{}, syncAbandonedCause(ctx)
		}
		return SyncResponse{}, syncTargetProblem(s, ctx, err)
	}
	if s.syncStopping(ctx) {
		return SyncResponse{}, errServiceStopping
	}
	return s.syncResponse(target)
}

func (s *Service) syncResponse(target string) (SyncResponse, error) {
	row, found, err := s.store.targetByKey(s.db, s.repoKey(), target)
	if err != nil {
		return SyncResponse{}, newStoreProblem(s, "loading target", err)
	}
	if !found {
		return SyncResponse{}, newNotFoundProblem("target not found", "target is not registered")
	}
	if row.InvalidAt != nil {
		return SyncResponse{}, newNotFoundProblem("target not found", "target branch does not exist")
	}
	observed := s.clock.Now().UTC()
	if row.ObservedAt != nil {
		observed = row.ObservedAt.UTC()
	}
	return SyncResponse{Cursor: row.LastCursor, ObservedAt: observed}, nil
}

func syncTargetProblem(s *Service, ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if s.syncStopping(ctx) {
		return baseServerProblem()
	}
	if syncAbandoned(ctx) && isContextError(err) {
		return syncAbandonedCause(ctx)
	}
	if errors.Is(err, errSyncDeadline) {
		return errSyncDeadline
	}
	if errors.Is(err, errServiceStopping) {
		return baseServerProblem()
	}
	var perr *problem.Error
	if errors.As(err, &perr) && perr != nil {
		return perr
	}
	if errors.Is(err, errActorStopped) {
		return newInternalProblem(s, err)
	}
	var ghErr *github.Error
	if errors.As(err, &ghErr) && ghErr != nil {
		return problemFromGitHub(ghErr, "target branch not found", "")
	}
	if isContextError(err) {
		return githubContextProblem(s, err)
	}
	return newInternalProblem(s, err)
}
