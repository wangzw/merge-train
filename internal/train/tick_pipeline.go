package train

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/github"
)

type pipelineDeps struct {
	svc            *Service
	arb            *arbiter
	act            *actionExecutor
	repoRoot       string
	failureTimeout time.Duration
}

// ExtendTick runs the post-commit tick stages for one target in their fixed order.
func (d *pipelineDeps) ExtendTick(ctx context.Context, a *targetActor, st *tickState) error {
	if d == nil || d.svc == nil || a == nil || st == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	now := st.At.UTC()
	if st.At.IsZero() {
		now = d.svc.clockNow()
	}
	if err := stagePollChecks(ctx, d.svc, d.arb, d.act, a, st, now); err != nil {
		return err
	}
	if _, err := stageFailureTimeout(ctx, d.svc, d.arb, d.act, a, st, now, d.failureTimeout); err != nil {
		return err
	}
	landErr := stageLandAndBreakage(ctx, d.svc, d.arb, d.act, d.repoRoot, a, st, now)
	scheduleErr := stageSchedule(ctx, d.svc, d.arb, d.act, a, st, now)
	if landErr != nil || scheduleErr != nil {
		return joinStageErrors(landErr, scheduleErr)
	}
	return nil
}

type capacityPoller struct {
	svc      *Service
	arb      *arbiter
	clk      clock.Clock
	logger   *slog.Logger
	interval time.Duration

	controlMu sync.Mutex
	roundMu   sync.Mutex
	mu        sync.Mutex
	started   bool
	cancel    context.CancelFunc
	done      chan struct{}
	roundDone chan struct{}
}

func newCapacityPoller(s *Service, arb *arbiter) *capacityPoller {
	p := &capacityPoller{
		svc:      s,
		arb:      arb,
		clk:      clock.Real(),
		logger:   slog.Default(),
		interval: defaultPollInterval,
	}
	if s != nil {
		if s.clock != nil {
			p.clk = s.clock
		}
		if s.logger != nil {
			p.logger = s.logger
		}
		if s.cfg.PollInterval > 0 {
			p.interval = s.cfg.PollInterval
		}
	}
	return p
}

// Start launches the capacity refresh loop.
func (p *capacityPoller) Start(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.controlMu.Lock()
	defer p.controlMu.Unlock()

	p.mu.Lock()
	if p.started {
		p.mu.Unlock()
		return nil
	}
	if p.svc == nil || p.arb == nil {
		p.mu.Unlock()
		return errors.New("train: capacity poller is not configured")
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	p.started = true
	p.cancel = cancel
	p.done = done
	p.mu.Unlock()

	go func() {
		defer close(done)
		p.loop(runCtx)
	}()
	return nil
}

// Stop cancels the capacity refresh loop and waits for it to exit.
func (p *capacityPoller) Stop(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.controlMu.Lock()
	defer p.controlMu.Unlock()

	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return nil
	}
	cancel := p.cancel
	done := p.done
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	p.mu.Lock()
	if p.done == done {
		p.started = false
		p.cancel = nil
		p.done = nil
	}
	p.mu.Unlock()
	return nil
}

// WaitIdle waits for an in-flight refresh and for the arbiter queue to drain.
func (p *capacityPoller) WaitIdle(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.mu.Lock()
		roundDone := p.roundDone
		p.mu.Unlock()
		if roundDone != nil {
			select {
			case <-roundDone:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if p.arb != nil && p.arb.queuedCount() > 0 {
			timer := time.NewTimer(time.Millisecond)
			select {
			case <-timer.C:
				continue
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		return nil
	}
}

func (p *capacityPoller) loop(ctx context.Context) {
	for {
		interval := p.interval
		if interval <= 0 {
			interval = defaultPollInterval
		}
		select {
		case <-ctx.Done():
			return
		case <-p.clk.After(interval):
		}
		if ctx.Err() != nil {
			return
		}
		_ = p.refreshOnce(ctx)
		if ctx.Err() != nil {
			return
		}
	}
}

func (p *capacityPoller) refreshOnce(ctx context.Context) error {
	if p == nil || p.arb == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p.roundMu.Lock()
	defer p.roundMu.Unlock()

	done := make(chan struct{})
	p.mu.Lock()
	p.roundDone = done
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		if p.roundDone == done {
			p.roundDone = nil
		}
		p.mu.Unlock()
		close(done)
	}()

	now := p.clk.Now().UTC()
	var firstErr error
	if p.svc != nil {
		gh := p.svc.githubFor(p.svc.cfg.DefaultTarget)
		if gh == nil {
			p.logWarn("train capacity snapshot unavailable", "error", "GitHub client is not configured")
		} else {
			snapshot, err := fetchCapacitySnapshot(ctx, gh, p.svc.cfg.SelfHostedLabels, p.svc.cfg.MaxConcurrentJobs, now)
			if err != nil {
				if ctx.Err() == nil {
					p.logWarn("train capacity snapshot failed", "error", err)
				}
				firstErr = err
			} else {
				p.arb.UpdateSnapshot(snapshot)
			}
		}
	}
	expired := p.arb.ExpirePending(now, p.interval)
	if err := p.handBackExpired(ctx, expired); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func (p *capacityPoller) handBackExpired(ctx context.Context, expired []segmentCandidate) error {
	if len(expired) == 0 || p.svc == nil {
		return nil
	}
	targets := make([]string, 0)
	seen := make(map[string]bool, len(expired))
	for _, candidate := range expired {
		if candidate.Target == "" || seen[candidate.Target] {
			continue
		}
		seen[candidate.Target] = true
		targets = append(targets, candidate.Target)
	}
	sort.Strings(targets)
	var firstErr error
	for _, target := range targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		actor, err := p.svc.ensureActor(target)
		if err != nil {
			if ctx.Err() == nil {
				p.logWarn("train expired segment handoff failed", "target", target, "error", err)
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if err := actor.run(ctx, func() error {
			return actor.tick(ctx)
		}); err != nil && ctx.Err() == nil {
			p.logWarn("train expired segment reconcile failed", "target", target, "error", err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (p *capacityPoller) logWarn(msg string, args ...any) {
	if p != nil && p.logger != nil {
		p.logger.Warn(msg, args...)
	}
}

func (s *Service) bootstrapRuntime(ctx context.Context) {
	if s == nil || s.arb == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	now := s.clockNow()
	snapshot := capacitySnapshot{
		SelfHosted:        make(map[string]runnerCapacity),
		MaxConcurrentJobs: cloneInt(s.cfg.MaxConcurrentJobs),
		PoolConflicts:     make(map[string]bool),
		ObservedAt:        now,
	}
	gh := s.githubFor(s.cfg.DefaultTarget)
	if gh == nil {
		s.logWarn("train startup capacity snapshot unavailable", "error", "GitHub client is not configured")
	} else if fetched, err := fetchCapacitySnapshot(ctx, gh, s.cfg.SelfHostedLabels, s.cfg.MaxConcurrentJobs, now); err != nil {
		if ctx.Err() == nil {
			s.logWarn("train startup capacity snapshot failed", "error", err)
		}
	} else {
		snapshot = fetched
	}
	seeds, err := s.reservationSeeds(ctx, now)
	if err != nil {
		s.logWarn("train startup reservation rebuild failed", "error", err)
		seeds = nil
	}
	s.arb.Rebuild(seeds, snapshot)
	if s.act != nil {
		if err := s.act.ReconcilePending(ctx); err != nil && ctx.Err() == nil {
			s.logWarn("train startup action reconciliation failed", "error", err)
		}
	}
}

func (s *Service) reservationSeeds(ctx context.Context, now time.Time) ([]reservationSeed, error) {
	seeds := make([]reservationSeed, 0)
	if s == nil || s.store == nil || s.db == nil {
		return seeds, nil
	}
	targets, err := s.store.listTargets(s.db)
	if err != nil {
		return nil, err
	}
	repo := s.repoKey()
	estimate := estimateCapacityPools(s)
	for _, row := range targets {
		if row.Repo != repo || row.InvalidAt != nil {
			continue
		}
		segments, err := s.store.openSegments(s.db, row.Repo, row.Target)
		if err != nil {
			return nil, err
		}
		for _, seg := range segments {
			if seg.State != "checking" || seg.Ended != nil {
				continue
			}
			pools := latestSegmentDemand(s.store, s.db, seg.ID)
			if len(pools) == 0 {
				pools = estimate
			}
			runID := int64(0)
			if runs, err := s.store.runsForSegment(s.db, seg.ID); err != nil {
				return nil, err
			} else {
				for i := len(runs) - 1; i >= 0; i-- {
					if runs[i].GitHubRunID > 0 {
						runID = runs[i].GitHubRunID
						break
					}
				}
			}
			var jobs []github.Job
			if runID > 0 {
				if gh := s.githubFor(row.Target); gh != nil {
					fetched, err := gh.RunJobs(ctx, runID)
					if err != nil {
						if ctx.Err() == nil {
							s.logWarn("train startup job snapshot failed", "target", row.Target, "segment_id", seg.ID, "run_id", runID, "error", err)
						}
					} else {
						jobs = fetched
					}
				}
			}
			for _, pool := range arbiterSortedPoolNames(pools) {
				if pool == "" || pools[pool] <= 0 {
					continue
				}
				seeds = append(seeds, reservationSeed{
					Target:    row.Target,
					SegmentID: int(seg.ID),
					Pool:      pool,
					Demand:    pools[pool],
					State:     arbiterPendingState,
					RunID:     runID,
					CreatedAt: now.UTC(),
					Jobs:      jobs,
				})
			}
		}
	}
	return seeds, nil
}

func estimateCapacityPools(s *Service) map[string]int {
	pools := make(map[string]int)
	if s == nil {
		return pools
	}
	if s.cfg.MaxConcurrentJobs != nil {
		pools[arbiterHostedPool] = 1
	}
	seen := make(map[string]bool, len(s.cfg.SelfHostedLabels))
	for _, label := range s.cfg.SelfHostedLabels {
		if label == "" || seen[label] {
			continue
		}
		seen[label] = true
		pools[label] = 1
	}
	return pools
}

func (s *Service) clockNow() time.Time {
	if s != nil && s.clock != nil {
		return s.clock.Now().UTC()
	}
	return time.Now().UTC()
}

func (s *Service) logWarn(msg string, args ...any) {
	if s != nil && s.logger != nil {
		s.logger.Warn(msg, args...)
	}
}

func (a *arbiter) queuedCount() int {
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.queue)
}

func (s *Service) arbiterQueueEmpty() bool {
	arb := s.failureArbiter()
	if arb == nil {
		return true
	}
	return arb.queuedCount() == 0
}

var _ backgroundService = (*capacityPoller)(nil)
