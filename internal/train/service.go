package train

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/metrics"
)

// Options configures a train Service.
type Options struct {
	// Config is the train configuration.
	Config Config
	// RepoRoot is the repository root used for git validation.
	RepoRoot string
	// DB is the project database handle.
	DB *gorm.DB
	// Logger receives service logs; nil uses slog.Default.
	Logger *slog.Logger
	// Clock supplies time; nil uses clock.Real.
	Clock clock.Clock
	// Recorder receives metric samples; nil uses metrics.NewNoop.
	Recorder metrics.Recorder
	// GitHub replaces the per-target client built from configuration; nil builds a github.Factory.
	GitHub github.Client
	// GitHubToken overrides MERGE_TRAIN_GITHUB_TOKEN when GitHub is nil.
	GitHubToken string
}

// Service holds the train module state shared by the HTTP, MCP and test entry points.
type Service struct {
	cfg           Config
	repoRoot      string
	fetchLock     *cancelableLock
	db            *gorm.DB
	store         *store
	logger        *slog.Logger
	clock         clock.Clock
	recorder      metrics.Recorder
	githubClient  github.Client
	githubFactory github.Factory

	extensions        []backgroundService
	startedExtensions []backgroundService
	tickExtension     tickExtension
	statusSource      statusSource
	extensionsStarted bool
	voidSegmentHook   voidedSegmentHook
	pendingActionHook pendingActionHook
	targetMissingHook targetMissingCleanupHook
	arb               *arbiter
	act               *actionExecutor

	regMu           sync.Mutex
	regLocks        map[string]*targetRegistrationLock
	reservedTargets map[string]struct{}
	activity        atomic.Uint64
	scheduleMu      sync.Mutex
	mu              sync.Mutex
	lifecycleMu     sync.Mutex
	actors          map[string]*targetActor
	retiring        map[*targetActor]struct{}
	started         bool
	stopping        bool
	workCtx         context.Context
	workCancel      context.CancelFunc
	tickDone        chan struct{}
	rounds          int
	roundChange     chan struct{}
	syncWorks       int
	syncWorkChange  chan struct{}
	workMu          sync.Mutex
	workLocks       map[string]*cancelableLock

	pushTimeout     time.Duration
	judgmentTimeout time.Duration
	landingWait     time.Duration
	submitTimeout   time.Duration
}

// New builds a Service from opts, applying defaults for nil dependencies.
// It returns *problem.ConfigError for invalid configuration or a missing GitHub token, and the github.New error when GitHub client construction fails.
func New(opts Options) (*Service, error) {
	cfg := normalizeConfig(opts.Config)
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	clk := opts.Clock
	if clk == nil {
		clk = clock.Real()
	}
	var recorder metrics.Recorder
	if opts.Recorder != nil {
		recorder = opts.Recorder
	} else {
		recorder, _ = metrics.NewNoop()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	workCtx, workCancel := context.WithCancel(context.Background())
	svc := &Service{
		cfg:             cfg,
		repoRoot:        opts.RepoRoot,
		fetchLock:       newCancelableLock(),
		db:              opts.DB,
		logger:          logger,
		clock:           clk,
		recorder:        recorder,
		actors:          make(map[string]*targetActor),
		workCtx:         workCtx,
		workCancel:      workCancel,
		pushTimeout:     defaultLandingPushTimeout,
		judgmentTimeout: defaultLandingJudgmentTimeout,
		landingWait:     defaultLandingUnknownWait,
		submitTimeout:   defaultSubmitTimeout,
	}
	if opts.DB != nil {
		svc.store = newStore(opts.DB)
	}

	if opts.GitHub != nil {
		svc.githubClient = opts.GitHub
		svc.wireRuntime()
		return svc, nil
	}

	token := strings.TrimSpace(opts.GitHubToken)
	if token == "" {
		token = strings.TrimSpace(os.Getenv(githubTokenEnv))
	}
	if token == "" {
		return nil, newConfigError(githubTokenEnv, "empty",
			"serve requires a GitHub token; set MERGE_TRAIN_GITHUB_TOKEN in the serve process environment; under systemd, set it in ~/.config/merge-train/github.env (loaded by the systemd unit through EnvironmentFile) or in the systemd user manager environment")
	}
	factory, err := github.New(github.Config{
		Owner:      cfg.GitHub.Owner,
		Repo:       cfg.GitHub.Repo,
		BaseURL:    cfg.GitHub.BaseURL,
		Token:      token,
		Now:        clk.Now,
		After:      clk.After,
		BackoffMax: githubBackoffMax(cfg.PollInterval),
		Recorder:   recorder,
	})
	if err != nil {
		return nil, err
	}
	svc.githubFactory = factory
	svc.wireRuntime()
	return svc, nil
}

func (s *Service) wireRuntime() {
	if s == nil {
		return
	}
	arb := newArbiter(s.cfg.SelfHostedLabels, s.cfg.MaxConcurrentJobs)
	act := newActionExecutor(s)
	act.Register(actionKindCreateCheckRequest, createCheckRequestHandler(s, arb))
	registerRerunFailedJobsHandler(s, act)

	hook := &postCommitHooks{arb: arb, act: act}
	s.arb = arb
	s.act = act
	s.voidSegmentHook = hook
	s.pendingActionHook = hook
	s.targetMissingHook = hook
	s.tickExtension = &pipelineDeps{
		svc:            s,
		arb:            arb,
		act:            act,
		repoRoot:       s.repoRoot,
		failureTimeout: s.cfg.FailureTimeout,
	}
	s.statusSource = &serviceStatusSource{svc: s}
	s.extensions = []backgroundService{
		newCleanupLoop(s),
		act,
		newCapacityPoller(s, arb),
		newRunFollower(s),
	}
}

func (s *Service) githubFor(target string) github.Client {
	if s == nil {
		return nil
	}
	if s.githubClient != nil {
		return s.githubClient
	}
	if s.githubFactory != nil {
		return s.githubFactory.View(target)
	}
	return nil
}

func (s *Service) failureArbiter() *arbiter {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	arb := s.arb
	pending := s.pendingActionHook
	voiding := s.voidSegmentHook
	s.mu.Unlock()
	if arb != nil {
		return arb
	}
	if hook, ok := pending.(*postCommitHooks); ok && hook != nil && hook.arb != nil {
		return hook.arb
	}
	if hook, ok := voiding.(*postCommitHooks); ok && hook != nil && hook.arb != nil {
		return hook.arb
	}
	return nil
}

func (s *Service) failureActionExecutor() *actionExecutor {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	act := s.act
	pending := s.pendingActionHook
	voiding := s.voidSegmentHook
	s.mu.Unlock()
	if act != nil {
		return act
	}
	if hook, ok := pending.(*postCommitHooks); ok && hook != nil && hook.act != nil {
		return hook.act
	}
	if hook, ok := voiding.(*postCommitHooks); ok && hook != nil && hook.act != nil {
		return hook.act
	}
	return nil
}

func (s *Service) attachActionExecutor(x *actionExecutor) {
	if s == nil || x == nil {
		return
	}
	s.mu.Lock()
	if s.act == nil {
		s.act = x
	}
	s.mu.Unlock()
}

func (s *Service) repoKey() string {
	if s == nil {
		return ""
	}
	return s.cfg.GitHub.Owner + "/" + s.cfg.GitHub.Repo
}

func (s *Service) gitRepo() *gitRepo {
	if s == nil {
		return newGitRepo("")
	}
	if s.fetchLock == nil {
		return newGitRepo(s.repoRoot)
	}
	return &gitRepo{root: s.repoRoot, fetchLock: s.fetchLock}
}

func (s *Service) workContext() context.Context {
	if s == nil {
		return context.Background()
	}
	s.mu.Lock()
	ctx := s.workCtx
	s.mu.Unlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func (s *Service) workLock(target string) *cancelableLock {
	s.workMu.Lock()
	defer s.workMu.Unlock()
	if s.workLocks == nil {
		s.workLocks = make(map[string]*cancelableLock)
	}
	lock := s.workLocks[target]
	if lock == nil {
		lock = newCancelableLock()
		s.workLocks[target] = lock
	}
	return lock
}

func (s *Service) broadcastRoundChangeLocked() {
	if s.roundChange == nil {
		return
	}
	close(s.roundChange)
	s.roundChange = make(chan struct{})
}

func (s *Service) trackRound() func() {
	if s == nil {
		return func() {}
	}
	s.mu.Lock()
	s.rounds++
	s.activity.Add(1)
	s.broadcastRoundChangeLocked()
	s.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			s.rounds--
			s.activity.Add(1)
			s.broadcastRoundChangeLocked()
			s.mu.Unlock()
		})
	}
}

func (s *Service) roundState() (int, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.roundChange == nil {
		s.roundChange = make(chan struct{})
	}
	return s.rounds, s.roundChange
}

func (s *Service) trackSyncWork() func() {
	if s == nil {
		return func() {}
	}
	s.mu.Lock()
	s.syncWorks++
	s.broadcastSyncWorkLocked()
	s.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			s.syncWorks--
			s.broadcastSyncWorkLocked()
			s.mu.Unlock()
		})
	}
}

func (s *Service) broadcastSyncWorkLocked() {
	if s.syncWorkChange == nil {
		return
	}
	close(s.syncWorkChange)
	s.syncWorkChange = make(chan struct{})
}

func (s *Service) waitSyncWork(ctx context.Context) error {
	for {
		s.mu.Lock()
		if s.syncWorks == 0 {
			s.mu.Unlock()
			return nil
		}
		if s.syncWorkChange == nil {
			s.syncWorkChange = make(chan struct{})
		}
		ch := s.syncWorkChange
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *Service) isStopping() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopping
}

func (s *Service) isActorGoroutine(target string, goid uint64) bool {
	if s == nil || goid == 0 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.actors {
		if a.target == target && a.goid == goid {
			return true
		}
	}
	for a := range s.retiring {
		if a.target == target && a.goid == goid {
			return true
		}
	}
	return false
}

func (s *Service) actorGoroutines() map[uint64]string {
	out := make(map[uint64]string)
	if s == nil {
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.actors {
		if a.goid != 0 {
			out[a.goid] = a.target
		}
	}
	for a := range s.retiring {
		if a.goid != 0 {
			out[a.goid] = a.target
		}
	}
	return out
}

func githubBackoffMax(pollInterval time.Duration) time.Duration {
	const cap = 20 * time.Second
	if pollInterval > cap {
		return cap
	}
	return pollInterval
}
