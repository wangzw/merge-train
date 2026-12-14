package train

import (
	"context"
	"errors"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

// Sync runs one reconciliation tick for an existing target and waits up to 30
// seconds for it to finish, returning the latest event cursor and observed
// time. Disallowed targets return invalid-request, unregistered targets and
// missing branches return not-found, an unfinished tick returns timeout, and
// GitHub or landing failures map to problem errors. It writes no audit event.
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

	type syncWorkResult struct {
		response SyncResponse
		err      error
	}
	timeout := s.clock.After(syncTimeout)
	done := make(chan syncWorkResult, 1)
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	go func() {
		response, err := s.syncTarget(workCtx, in.Target)
		done <- syncWorkResult{response: response, err: err}
	}()

	select {
	case result := <-done:
		return result.response, result.err
	case <-timeout:
		cancelWork()
		return SyncResponse{}, newSyncTimeoutProblem()
	case <-ctx.Done():
		cancelWork()
		return SyncResponse{}, contextProblem(s, ctx.Err())
	}
}

func (s *Service) syncTarget(ctx context.Context, target string) (SyncResponse, error) {
	row, found, err := s.store.targetByKey(s.db, s.repoKey(), target)
	if err != nil {
		return SyncResponse{}, newStoreProblem(s, "loading target", err)
	}
	if !found {
		return SyncResponse{}, newNotFoundProblem("target not found", "target is not registered")
	}
	var actor *targetActor
	if row.InvalidAt != nil {
		var perr *problem.Error
		actor, perr = s.actorFor(ctx, target, targetAutoRegister)
		if perr != nil {
			return SyncResponse{}, perr
		}
	} else {
		actor, err = s.ensureActor(target)
		if err != nil {
			return SyncResponse{}, syncTargetProblem(s, err)
		}
	}
	var response SyncResponse
	err = actor.run(ctx, func() error {
		if err := actor.tick(ctx); err != nil {
			return err
		}
		row, found, err := s.store.targetByKey(s.db, actor.repo, target)
		if err != nil {
			return err
		}
		if !found {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if row.InvalidAt != nil {
			return newNotFoundProblem("target not found", "target branch does not exist")
		}
		observed := s.clock.Now().UTC()
		if row.ObservedAt != nil {
			observed = row.ObservedAt.UTC()
		}
		response = SyncResponse{Cursor: row.LastCursor, ObservedAt: observed}
		return nil
	})
	if err != nil {
		return SyncResponse{}, syncTargetProblem(s, err)
	}
	return response, nil
}

func syncTargetProblem(s *Service, err error) *problem.Error {
	if err == nil {
		return nil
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
