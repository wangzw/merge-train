package train

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
)

type targetRegistrationLock struct {
	lock *cancelableLock
	refs int
}

var (
	errRegistrationLimitReached = errors.New("train: max targets reached")
	errTargetAlreadyExists      = errors.New("train: target already exists")
)

// Start creates the default target record, starts the periodic ticker and
// background extensions, and brings target actors up.
func (s *Service) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return nil
	}
	stopping := s.stopping
	s.mu.Unlock()
	if stopping {
		return errors.New("train: service is stopping")
	}
	if s.store == nil || s.db == nil {
		return errors.New("train: database is not configured")
	}

	now := s.clock.Now().UTC()
	repo := s.repoKey()
	if _, found, err := s.store.targetByKey(s.db, repo, s.cfg.DefaultTarget); err != nil {
		return fmt.Errorf("train: reading default target: %w", err)
	} else if !found {
		row := targetRow{Repo: repo, Target: s.cfg.DefaultTarget, Updated: now}
		if err := s.store.createTarget(s.db, row); err != nil {
			return fmt.Errorf("train: creating default target: %w", err)
		}
	}

	rows, err := s.store.listTargets(s.db)
	if err != nil {
		return fmt.Errorf("train: listing targets: %w", err)
	}
	s.mu.Lock()
	for _, row := range rows {
		if row.Repo == repo && row.InvalidAt == nil {
			s.ensureActorLocked(row.Target)
		}
	}
	exts := append([]backgroundService(nil), s.extensions...)
	s.mu.Unlock()

	startedExts := make([]backgroundService, 0, len(exts))
	for _, ext := range exts {
		if ext == nil {
			continue
		}
		if err := ext.Start(ctx); err != nil {
			for i := len(startedExts) - 1; i >= 0; i-- {
				_ = startedExts[i].Stop(ctx)
			}
			_ = s.stopActors(ctx)
			return err
		}
		startedExts = append(startedExts, ext)
	}

	startupTick := s.startupWorkPending()
	s.bootstrapRuntime(ctx)

	runCtx, cancel := context.WithCancel(ctx)
	tickDone := make(chan struct{})
	tickerReady := make(chan struct{})
	s.mu.Lock()
	s.tickCancel = cancel
	s.tickDone = tickDone
	s.startedExtensions = append([]backgroundService(nil), startedExts...)
	s.extensionsStarted = len(startedExts) > 0
	s.started = true
	s.mu.Unlock()

	if startupTick {
		s.periodicTick(ctx)
	}

	go func() {
		defer close(tickDone)
		s.tickerLoop(runCtx, tickerReady)
	}()
	<-tickerReady
	return nil
}

func (s *Service) startupWorkPending() bool {
	if s == nil || s.db == nil {
		return false
	}
	var openSegments int64
	if err := s.db.Table("segments").Where("repo = ? AND ended IS NULL", s.repoKey()).Count(&openSegments).Error; err != nil {
		s.logWarn("train startup segment scan failed", "error", err)
		return false
	}
	if openSegments > 0 {
		return true
	}
	var pendingActions int64
	if err := s.db.Table("actions").Where("status = ?", string(actionPending)).Count(&pendingActions).Error; err != nil {
		s.logWarn("train startup action scan failed", "error", err)
		return false
	}
	return pendingActions > 0
}

// Stop cancels the ticker, stops background extensions in order, closes target
// watchers and waiters, drains actor mailboxes and waits for actors to exit.
func (s *Service) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	s.mu.Lock()
	s.stopping = true
	started := s.started
	extStarted := s.extensionsStarted
	exts := append([]backgroundService(nil), s.extensions...)
	if len(s.startedExtensions) > 0 {
		exts = append([]backgroundService(nil), s.startedExtensions...)
	}
	act := s.act
	cancel := s.tickCancel
	tickDone := s.tickDone
	s.mu.Unlock()

	var errs []error
	drained := true
	if cancel != nil {
		cancel()
	}
	if tickDone != nil {
		select {
		case <-tickDone:
		default:
			select {
			case <-tickDone:
			case <-ctx.Done():
				errs = append(errs, ctx.Err())
				drained = false
			}
		}
	}
	stoppedAct := false
	if started && extStarted {
		for _, ext := range exts {
			if ext == nil {
				continue
			}
			if ext == act {
				stoppedAct = true
			}
			if err := ext.Stop(ctx); err != nil {
				errs = append(errs, err)
				if isContextError(err) {
					drained = false
				}
			}
		}
	}
	if act != nil && !stoppedAct {
		if err := act.Stop(ctx); err != nil {
			errs = append(errs, err)
			if isContextError(err) {
				drained = false
			}
		}
	}

	actors := s.trackedActorsSnapshot()
	for _, a := range actors {
		a.beginStop()
	}
	for _, a := range actors {
		select {
		case <-a.done:
			continue
		default:
		}
		select {
		case <-a.done:
		case <-ctx.Done():
			errs = append(errs, ctx.Err())
			drained = false
		}
		if !drained {
			break
		}
	}
	if !drained {
		return errors.Join(errs...)
	}

	s.mu.Lock()
	s.actors = make(map[string]*targetActor)
	s.retiring = nil
	s.started = false
	s.startedExtensions = nil
	s.extensionsStarted = false
	s.tickCancel = nil
	s.tickDone = nil
	s.stopping = false
	s.mu.Unlock()
	return errors.Join(errs...)
}

// WaitIdle waits until background extensions, actor mailboxes, commits and
// watchers are all empty.
func (s *Service) WaitIdle(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		s.mu.Lock()
		exts := append([]backgroundService(nil), s.extensions...)
		s.mu.Unlock()
		before := s.activity.Load()
		for _, ext := range exts {
			if ext == nil {
				continue
			}
			if err := ext.WaitIdle(ctx); err != nil {
				return err
			}
		}
		actors := s.trackedActorsSnapshot()
		allIdle := true
		chans := make([]<-chan struct{}, 0, len(actors))
		for _, a := range actors {
			idle, ch := a.idleState()
			if !idle {
				allIdle = false
				if ch != nil {
					chans = append(chans, ch)
				}
			}
		}
		if allIdle {
			if !s.arbiterQueueEmpty() {
				timer := time.NewTimer(time.Millisecond)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				}
				continue
			}
			if s.activity.Load() == before {
				return nil
			}
			continue
		}
		if err := waitAnyChan(ctx, chans); err != nil {
			return err
		}
	}
}

func waitAnyChan(ctx context.Context, chans []<-chan struct{}) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cases := make([]reflect.SelectCase, 0, len(chans)+1)
	ctxIdx := -1
	if done := ctx.Done(); done != nil {
		ctxIdx = len(cases)
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(done)})
	}
	for _, ch := range chans {
		if ch == nil {
			continue
		}
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ch)})
	}
	if len(cases) == 0 {
		return nil
	}
	chosen, _, _ := reflect.Select(cases)
	if ctxIdx >= 0 && chosen == ctxIdx {
		return ctx.Err()
	}
	return nil
}

// TickNow runs one tick for an already registered target and waits for it to
// finish.
func (s *Service) TickNow(ctx context.Context, target string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil || !s.cfg.allowsTarget(target) {
		return newNotFoundProblem("target not found", "target is not registered")
	}
	a, ok := s.actorByTarget(target)
	if !ok {
		if s.store == nil || s.db == nil {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		row, found, err := s.store.targetByKey(s.db, s.repoKey(), target)
		if err != nil {
			return err
		}
		if !found {
			return newNotFoundProblem("target not found", "target is not registered")
		}
		if row.InvalidAt != nil {
			return nil
		}
		a, err = s.ensureActor(target)
		if err != nil {
			return err
		}
	}
	err := a.run(ctx, func() error {
		return a.tick(ctx)
	})
	if err == nil && a.isStopping() {
		select {
		case <-a.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (s *Service) tickerLoop(ctx context.Context, ready chan<- struct{}) {
	interval := s.cfg.PollInterval
	if interval <= 0 {
		interval = defaultPollInterval
	}
	first := true
	for {
		timer := s.clock.After(interval)
		if first {
			first = false
			if ready != nil {
				close(ready)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-timer:
		}
		s.periodicTick(ctx)
	}
}

func (s *Service) periodicTick(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	for _, a := range s.actorsSnapshot() {
		if ctx.Err() != nil {
			return
		}
		err := a.run(ctx, func() error {
			return a.tick(ctx)
		})
		if err == nil || ctx.Err() != nil || errors.Is(err, errActorStopped) {
			continue
		}
		if s.logger != nil {
			s.logger.Warn("train target tick failed", "target", a.target, "error", err)
		}
	}
}

func (s *Service) actorByTarget(target string) (*targetActor, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.actors[target]
	return a, a != nil
}

func (s *Service) actorsSnapshot() []*targetActor {
	s.mu.Lock()
	actors := make([]*targetActor, 0, len(s.actors))
	for _, a := range s.actors {
		actors = append(actors, a)
	}
	s.mu.Unlock()
	sort.Slice(actors, func(i, j int) bool {
		return actors[i].target < actors[j].target
	})
	return actors
}

func (s *Service) trackedActorsSnapshot() []*targetActor {
	s.mu.Lock()
	seen := make(map[*targetActor]struct{}, len(s.actors)+len(s.retiring))
	actors := make([]*targetActor, 0, len(s.actors)+len(s.retiring))
	for _, a := range s.actors {
		if _, ok := seen[a]; ok {
			continue
		}
		seen[a] = struct{}{}
		actors = append(actors, a)
	}
	for a := range s.retiring {
		if _, ok := seen[a]; ok {
			continue
		}
		seen[a] = struct{}{}
		actors = append(actors, a)
	}
	s.mu.Unlock()
	sort.Slice(actors, func(i, j int) bool {
		return actors[i].target < actors[j].target
	})
	return actors
}

func (s *Service) retireActor(a *targetActor) {
	if s == nil || a == nil {
		return
	}
	s.mu.Lock()
	if s.actors[a.target] == a {
		delete(s.actors, a.target)
	}
	if s.retiring == nil {
		s.retiring = make(map[*targetActor]struct{})
	}
	s.retiring[a] = struct{}{}
	s.mu.Unlock()
	a.beginStop()
}

func (s *Service) finishRetiredActor(a *targetActor) {
	s.mu.Lock()
	delete(s.retiring, a)
	s.mu.Unlock()
}

func (s *Service) ensureActor(target string) (*targetActor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.actors == nil {
		s.actors = make(map[string]*targetActor)
	}
	if a := s.actors[target]; a != nil {
		return a, nil
	}
	if s.stopping {
		return nil, errActorStopped
	}
	return s.ensureActorLocked(target), nil
}

func (s *Service) ensureActorLocked(target string) *targetActor {
	if s.actors == nil {
		s.actors = make(map[string]*targetActor)
	}
	if a := s.actors[target]; a != nil {
		return a
	}
	a := newTargetActor(s, target)
	s.actors[target] = a
	return a
}

func (s *Service) stopActors(ctx context.Context) error {
	actors := s.trackedActorsSnapshot()
	for _, a := range actors {
		a.beginStop()
	}
	var errs []error
	allDone := true
	for _, a := range actors {
		select {
		case <-a.done:
			continue
		default:
		}
		select {
		case <-a.done:
		case <-ctx.Done():
			errs = append(errs, ctx.Err())
			allDone = false
		}
		if !allDone {
			break
		}
	}
	if allDone {
		s.mu.Lock()
		s.actors = make(map[string]*targetActor)
		s.retiring = nil
		s.mu.Unlock()
	}
	return errors.Join(errs...)
}

func targetHasBaseline(row targetRow) bool {
	return row.TargetHead != "" || row.NextBase != "" || row.LastLandedHead != ""
}

func (s *Service) actorFor(ctx context.Context, target string, mode targetEntryMode) (*targetActor, *problem.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if target == "" {
		allowed := append([]string(nil), s.cfg.AllowedTargets...)
		return nil, newInvalidRequestProblem("target must be a non-empty branch name", problem.Extensions{
			"target":          target,
			"allowed_targets": allowed,
		})
	}
	if !s.cfg.allowsTarget(target) {
		allowed := append([]string(nil), s.cfg.AllowedTargets...)
		return nil, newInvalidRequestProblem("target is not allowed", problem.Extensions{
			"target":          target,
			"allowed_targets": allowed,
		})
	}
	if mode != targetAutoRegister && mode != targetExistingOnly {
		return nil, newInternalProblem(s, fmt.Errorf("train: unknown target entry mode %d", mode))
	}
	if s.store == nil || s.db == nil {
		return nil, newInternalProblem(s, errors.New("train: database is not configured"))
	}
	s.mu.Lock()
	stopping := s.stopping
	s.mu.Unlock()
	if stopping {
		return nil, newInternalProblem(s, errors.New("train: service is stopping"))
	}

	repo := s.repoKey()
	row, found, err := s.store.targetByKey(s.db, repo, target)
	if err != nil {
		return nil, newStoreProblem(s, "loading target", err)
	}
	if mode == targetExistingOnly {
		if !found || row.InvalidAt != nil {
			return nil, newNotFoundProblem("target not found", "target is not registered or is invalid")
		}
		a, err := s.ensureActor(target)
		if err != nil {
			return nil, newInternalProblem(s, err)
		}
		return a, nil
	}
	if found && row.InvalidAt == nil && targetHasBaseline(row) {
		a, err := s.ensureActor(target)
		if err != nil {
			return nil, newInternalProblem(s, err)
		}
		return a, nil
	}

	unlock, lockErr := s.lockTargetRegistration(ctx, target)
	if lockErr != nil {
		if perr := submitTimeLimitProblem(ctx, s, lockErr); perr != nil {
			return nil, perr
		}
		return nil, contextProblem(s, lockErr)
	}
	defer unlock()
	row, found, err = s.store.targetByKey(s.db, repo, target)
	if err != nil {
		return nil, newStoreProblem(s, "loading target", err)
	}
	if found && row.InvalidAt == nil && targetHasBaseline(row) {
		a, err := s.ensureActor(target)
		if err != nil {
			return nil, newInternalProblem(s, err)
		}
		return a, nil
	}
	s.mu.Lock()
	stopping = s.stopping
	s.mu.Unlock()
	if stopping {
		return nil, newInternalProblem(s, errors.New("train: service is stopping"))
	}

	reserved := false
	if !found {
		ok, err := s.reserveTargetSlot(target)
		if err != nil {
			return nil, newStoreProblem(s, "counting targets", err)
		}
		if !ok {
			return nil, newConflictProblem("max targets reached", "registered targets have reached max_targets", problem.Extensions{
				"max_targets": s.cfg.MaxTargets,
			})
		}
		reserved = true
		defer func() {
			if reserved {
				s.releaseTargetSlot(target)
			}
		}()
	}

	gh := s.githubFor(target)
	if gh == nil {
		return nil, newProblemError(http.StatusBadGateway, errorCodeGitHubError, "GitHub request failed", "GitHub client is not configured", nil, nil)
	}
	now := s.clock.Now().UTC()
	head, err := gh.BranchHead(ctx, target)
	if err != nil {
		if perr := submitTimeLimitProblem(ctx, s, err); perr != nil {
			return nil, perr
		}
		if isGitHubNotFound(err) {
			return s.registrationTargetMissing(ctx, target, found, row, now)
		}
		if isContextError(err) {
			return nil, githubContextProblem(s, err)
		}
		return nil, problemFromGitHub(err, "target branch not found", "")
	}
	if head == "" {
		return nil, newProblemError(http.StatusBadGateway, errorCodeGitHubError, "GitHub request failed", "GitHub returned an empty branch head", nil, nil)
	}

	if !found {
		created := targetRow{
			Repo:           repo,
			Target:         target,
			TargetHead:     head,
			NextBase:       head,
			LastLandedHead: head,
			ObservedAt:     &now,
			Updated:        now,
		}
		createErr := s.createReservedTarget(repo, target, created)
		if createErr == nil {
			if reserved {
				s.releaseTargetSlot(target)
				reserved = false
			}
			a, aerr := s.ensureActor(target)
			if aerr != nil {
				return nil, newInternalProblem(s, aerr)
			}
			return a, nil
		}
		if errors.Is(createErr, errRegistrationLimitReached) {
			return nil, newConflictProblem("max targets reached", "registered targets have reached max_targets", problem.Extensions{
				"max_targets": s.cfg.MaxTargets,
			})
		}
		if !errors.Is(createErr, errTargetAlreadyExists) {
			return nil, newStoreProblem(s, "creating target", createErr)
		}
		cur, ok, loadErr := s.store.targetByKey(s.db, repo, target)
		if loadErr != nil {
			return nil, newStoreProblem(s, "loading target", loadErr)
		}
		if !ok {
			return nil, newStoreProblem(s, "creating target", createErr)
		}
		row = cur
		found = true
	}
	if reserved {
		s.releaseTargetSlot(target)
		reserved = false
	}

	var a *targetActor
	var runErr error
	for attempt := 0; attempt < 3; attempt++ {
		a, err = s.ensureActor(target)
		if err != nil {
			return nil, newInternalProblem(s, err)
		}
		_, runErr = a.commit(ctx, func(tx *gorm.DB, _ *eventBatch) error {
			cur, ok, err := s.store.targetByKey(tx, repo, target)
			if err != nil {
				return err
			}
			if !ok {
				return errTargetUnavailable
			}
			if cur.InvalidAt == nil && targetHasBaseline(cur) {
				return nil
			}
			return s.store.updateTargetColumns(tx, repo, target, map[string]any{
				"target_head":      head,
				"next_base":        head,
				"last_landed_head": head,
				"observed_at":      now,
				"invalid_at":       nil,
				"updated":          now,
			})
		})
		if runErr == nil {
			current, ok := s.actorByTarget(target)
			if a.isStopping() || !ok || current != a {
				runErr = errActorStopped
			}
		}
		if !errors.Is(runErr, errActorStopped) {
			break
		}
	}
	if runErr != nil {
		if errors.Is(runErr, errTargetUnavailable) {
			return nil, newNotFoundProblem("target not found", "target is not registered")
		}
		if perr := submitTimeLimitProblem(ctx, s, runErr); perr != nil {
			return nil, perr
		}
		if isContextError(runErr) {
			return nil, contextProblem(s, runErr)
		}
		return nil, newStoreProblem(s, "updating target baseline", runErr)
	}
	return a, nil
}

func (s *Service) registrationTargetMissing(ctx context.Context, target string, found bool, row targetRow, now time.Time) (*targetActor, *problem.Error) {
	if !found {
		return nil, newNotFoundProblem("target not found", "target branch does not exist")
	}
	if row.InvalidAt != nil {
		if a, ok := s.actorByTarget(target); ok {
			a.wakeEvents()
		}
		return nil, newNotFoundProblem("target not found", "target branch does not exist")
	}
	a, err := s.ensureActor(target)
	if err != nil {
		return nil, newInternalProblem(s, err)
	}
	repo := s.repoKey()
	marked := false
	_, runErr := a.commit(ctx, func(tx *gorm.DB, _ *eventBatch) error {
		cur, ok, err := s.store.targetByKey(tx, repo, target)
		if err != nil {
			return err
		}
		if !ok {
			return errTargetUnavailable
		}
		if cur.InvalidAt != nil {
			return nil
		}
		if err := s.store.updateTargetColumns(tx, repo, target, map[string]any{
			"invalid_at": now,
			"updated":    now,
		}); err != nil {
			return err
		}
		marked = true
		return nil
	})
	if runErr != nil {
		if errors.Is(runErr, errTargetUnavailable) {
			return nil, newNotFoundProblem("target not found", "target is not registered")
		}
		if perr := submitTimeLimitProblem(ctx, s, runErr); perr != nil {
			return nil, perr
		}
		if isContextError(runErr) {
			return nil, contextProblem(s, runErr)
		}
		return nil, newStoreProblem(s, "marking target invalid", runErr)
	}
	if marked {
		a.closeWatchers()
	}
	return nil, newNotFoundProblem("target not found", "target branch does not exist")
}

func (s *Service) lockTargetRegistration(ctx context.Context, target string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.regMu.Lock()
	if s.regLocks == nil {
		s.regLocks = make(map[string]*targetRegistrationLock)
	}
	lock := s.regLocks[target]
	if lock == nil {
		lock = &targetRegistrationLock{lock: newCancelableLock()}
		s.regLocks[target] = lock
	}
	lock.refs++
	s.regMu.Unlock()

	releaseRef := func() {
		s.regMu.Lock()
		lock.refs--
		if lock.refs == 0 && s.regLocks[target] == lock {
			delete(s.regLocks, target)
		}
		s.regMu.Unlock()
	}
	unlock, err := lock.lock.lock(ctx)
	if err != nil {
		releaseRef()
		return nil, err
	}
	return func() {
		unlock()
		releaseRef()
	}, nil
}

func (s *Service) reserveTargetSlot(target string) (bool, error) {
	s.regMu.Lock()
	defer s.regMu.Unlock()
	if s.reservedTargets == nil {
		s.reservedTargets = make(map[string]struct{})
	}
	if _, ok := s.reservedTargets[target]; ok {
		return true, nil
	}
	count, err := s.countTargets()
	if err != nil {
		return false, err
	}
	if count+int64(len(s.reservedTargets)) >= int64(s.cfg.MaxTargets) {
		return false, nil
	}
	s.reservedTargets[target] = struct{}{}
	return true, nil
}

func (s *Service) releaseTargetSlot(target string) {
	s.regMu.Lock()
	delete(s.reservedTargets, target)
	s.regMu.Unlock()
}

func (s *Service) createReservedTarget(repo, target string, row targetRow) error {
	s.regMu.Lock()
	defer s.regMu.Unlock()
	if _, found, err := s.store.targetByKey(s.db, repo, target); err != nil {
		return err
	} else if found {
		return errTargetAlreadyExists
	}
	count, err := s.countTargets()
	if err != nil {
		return err
	}
	if count >= int64(s.cfg.MaxTargets) {
		return errRegistrationLimitReached
	}
	if err := s.store.createTarget(s.db, row); err != nil {
		if _, found, loadErr := s.store.targetByKey(s.db, repo, target); loadErr == nil && found {
			return errTargetAlreadyExists
		}
		return err
	}
	return nil
}

func (s *Service) countTargets() (int64, error) {
	var count int64
	err := s.db.Table("targets").Where("repo = ?", s.repoKey()).Count(&count).Error
	return count, err
}

func isGitHubNotFound(err error) bool {
	kind, ok := github.KindOf(err)
	return ok && kind == github.NotFound
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func contextProblem(s *Service, err error) *problem.Error {
	if s != nil && s.logger != nil && err != nil {
		if errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			s.logger.Info("train request canceled by caller", "error", err)
		} else {
			s.logger.Error("train request context ended", "error", err)
		}
	}
	return baseServerProblem()
}

func githubContextProblem(s *Service, err error) *problem.Error {
	if s != nil && s.logger != nil && err != nil {
		if errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			s.logger.Info("train request canceled by caller", "error", err)
		} else {
			s.logger.Error("train GitHub request failed", "error", err)
		}
	}
	detail := "GitHub request was canceled"
	if errors.Is(err, context.DeadlineExceeded) {
		detail = "GitHub request timed out"
	}
	return newProblemError(http.StatusBadGateway, errorCodeGitHubError, "GitHub request failed", detail, nil, nil)
}

func baseServerProblem() *problem.Error {
	return &problem.Error{
		Status: http.StatusInternalServerError,
		Title:  http.StatusText(http.StatusInternalServerError),
		Detail: "internal server error",
	}
}

func newInternalProblem(s *Service, err error) *problem.Error {
	if s != nil && s.logger != nil && err != nil {
		s.logger.Error("train internal error", "error", err)
	}
	return baseServerProblem()
}

func newStoreProblem(s *Service, action string, err error) *problem.Error {
	if s != nil && s.logger != nil && err != nil {
		s.logger.Error("train storage error", "action", action, "error", err)
	}
	return baseServerProblem()
}
