package testkit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"gorm.io/gorm"

	speedconfig "github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	yamlformat "github.com/vislake/speed/pkg/config/format/yaml"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	speeddb "github.com/vislake/speed/pkg/db"
	sqlite "github.com/vislake/speed/pkg/db/sqlite"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	speedmcp "github.com/vislake/speed/pkg/mcp"
	"github.com/vislake/speed/pkg/observability"
	"github.com/vislake/speed/pkg/ops"

	internalclock "github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/observe"
	"github.com/wangzw/merge-train/internal/problem"
	"github.com/wangzw/merge-train/internal/train"
)

const (
	l2LogModuleName     = "testkit-log"
	l2ClockModuleName   = "testkit-clock"
	l2MeterModuleName   = "testkit-meter"
	l2HTTPServerPath    = "/ready"
	l2ListenerName      = "loopback"
	l2ReadinessPoll     = 5 * time.Millisecond
	l2ShutdownAllowance = time.Second
)

var l2HTTPClient = &http.Client{Transport: &http.Transport{Proxy: nil}}

type l2Driver struct{}

func init() { registerTierDriver(TierL2, l2Driver{}) }

type l2Runtime struct {
	mu                    sync.Mutex
	running               bool
	address               string
	cancel                context.CancelFunc
	done                  chan error
	capture               *listenerLogCapture
	service               *train.Service
	db                    *gorm.DB
	lastRendered          []byte
	preserveProjectConfig bool
}

func (r *l2Runtime) setService(service *train.Service) {
	r.mu.Lock()
	r.service = service
	r.mu.Unlock()
}

func (r *l2Runtime) setDB(db *gorm.DB) {
	r.mu.Lock()
	r.db = db
	r.mu.Unlock()
}

var l2Runtimes sync.Map

func l2RuntimeFor(h *Harness) *l2Runtime {
	value, _ := l2Runtimes.LoadOrStore(h, &l2Runtime{})
	return value.(*l2Runtime)
}

func l2RuntimeIfPresent(h *Harness) *l2Runtime {
	value, ok := l2Runtimes.Load(h)
	if !ok {
		return nil
	}
	return value.(*l2Runtime)
}

type l2NoopMetrics struct {
	metrics.Recorder
	metrics.Reader
}

type l2Redaction struct{}

func (l2Redaction) AddKeys(...string) {}

func (l2Redaction) AddPattern(string, speedlog.Matcher) {}

type l2LoggerProvider struct {
	logger *slog.Logger
}

func (l *l2LoggerProvider) Named(name string) *slog.Logger {
	return l.logger.With(speedlog.ModuleAttrKey, name)
}

func (l *l2LoggerProvider) Redaction() speedlog.Redaction { return l2Redaction{} }

type l2LogHandler struct {
	capture *listenerLogCapture
	file    slog.Handler
}

func (h l2LogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.capture.Enabled(ctx, level) || (h.file != nil && h.file.Enabled(ctx, level))
}

func (h l2LogHandler) Handle(ctx context.Context, record slog.Record) error {
	if h.capture != nil {
		_ = h.capture.Handle(ctx, record.Clone())
	}
	if h.file != nil && h.file.Enabled(ctx, record.Level) {
		return h.file.Handle(ctx, record.Clone())
	}
	return nil
}

func (h l2LogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := l2LogHandler{capture: h.capture}
	if h.file != nil {
		next.file = h.file.WithAttrs(attrs)
	}
	return next
}

func (h l2LogHandler) WithGroup(name string) slog.Handler {
	next := l2LogHandler{capture: h.capture}
	if h.file != nil {
		next.file = h.file.WithGroup(name)
	}
	return next
}

func l2SpeedLogSchemaModule() core.Module {
	return core.Module{Name: l2LogSchemaModuleName, Resources: speedlog.Module().Resources}
}

func l2LogModule(provider *l2LoggerProvider) core.Module {
	return core.Module{
		Name:     l2LogModuleName,
		Provides: []core.Provision{{Token: (*speedlog.Logger)(nil)}},
		New: func(context.Context, *core.Registry) (any, error) {
			return provider, nil
		},
	}
}

func l2ClockModule(h *Harness) core.Module {
	return core.Module{
		Name:     l2ClockModuleName,
		Provides: []core.Provision{{Token: (*internalclock.Clock)(nil)}},
		New: func(context.Context, *core.Registry) (any, error) {
			return h.clock, nil
		},
	}
}

func l2MeterModule(h *Harness) core.Module {
	return core.Module{
		Name:     l2MeterModuleName,
		Provides: []core.Provision{{Token: (*observability.MeterProvider)(nil)}},
		New: func(context.Context, *core.Registry) (any, error) {
			return h.opt.meterProvider, nil
		},
	}
}

func l2OptionalCapability[T any](reg *core.Registry, what string) (T, error) {
	var zero T
	value, err := core.Resolve[T](reg)
	switch {
	case err == nil:
		return value, nil
	case errors.Is(err, core.ErrMissingProvider):
		return zero, nil
	default:
		return zero, fmt.Errorf("testkit: taking up %s: %w", what, err)
	}
}

func l2TrainModule(h *Harness, doc map[string]any, rt *l2Runtime) core.Module {
	module := train.Module()
	module.New = func(_ context.Context, reg *core.Registry) (any, error) {
		cfg, err := l2TrainConfigForDocument(h, doc)
		if err != nil {
			return nil, err
		}
		database, err := core.Resolve[speeddb.Database](reg)
		if err != nil {
			return nil, fmt.Errorf("train: taking up the database: %w", err)
		}
		if database == nil {
			return nil, errors.New("train: database capability is nil")
		}
		logger, err := l2TrainLogger(reg)
		if err != nil {
			return nil, err
		}
		clk, err := l2OptionalCapability[internalclock.Clock](reg, "the clock")
		if err != nil {
			return nil, err
		}
		recorder, err := l2OptionalCapability[metrics.Recorder](reg, "the metrics recorder")
		if err != nil {
			return nil, err
		}
		db := database.DB()
		service, err := train.New(train.Options{
			Config:   cfg,
			RepoRoot: h.projectDir,
			DB:       db,
			Logger:   logger,
			Clock:    clk,
			Recorder: recorder,
		})
		if err != nil {
			return nil, err
		}
		rt.setService(service)
		rt.setDB(db)
		return service, nil
	}
	return module
}

func l2TrainLogger(reg *core.Registry) (*slog.Logger, error) {
	delivered, err := l2OptionalCapability[speedlog.Logger](reg, "the logging capability")
	if err != nil {
		return nil, err
	}
	if delivered != nil {
		if logger := delivered.Named(train.ModuleName); logger != nil {
			return logger, nil
		}
	}
	return nil, nil
}

func l2BuildRegistry(h *Harness, doc map[string]any, rt *l2Runtime, logger *l2LoggerProvider) (*core.Registry, []string, bool, error) {
	reg := core.New()
	reg.Register(speedconfig.Module())
	reg.Register(yamlformat.Module())
	reg.Register(jsonformat.Module())
	reg.Register(filesource.Module())
	reg.Register(l2SpeedLogSchemaModule())
	reg.Register(l2HostSchemaModule())
	reg.Register(sqlite.Module())
	reg.Register(problem.Module())
	reg.Register(speedhttp.Module())
	reg.Register(ops.Module())
	reg.Register(speedmcp.Module())
	reg.Register(metrics.Module())
	reg.Register(l2ClockModule(h))
	reg.Register(l2LogModule(logger))
	reg.Register(l2TrainModule(h, doc, rt))
	reg.Register(observe.Module())

	participants := []string{
		l2ClockModuleName,
		l2LogModuleName,
		sqlite.ModuleName,
		problem.ModuleName,
		speedhttp.ModuleName,
		ops.ModuleName,
		speedmcp.ModuleName,
		train.ModuleName,
		observe.ModuleName,
	}
	metricsEnabled, err := configBoolValue(doc, "observe.metrics", true)
	if err != nil {
		return nil, nil, false, err
	}
	if metricsEnabled {
		participants = append(participants, metrics.ModuleName)
	}
	if h.opt.meterProvider != nil {
		reg.Register(l2MeterModule(h))
		participants = append(participants, l2MeterModuleName)
	}
	return reg, participants, metricsEnabled, nil
}

func (l2Driver) start(h *Harness) error {
	rt := l2RuntimeFor(h)
	rt.mu.Lock()
	if rt.running {
		rt.mu.Unlock()
		return errors.New("L2 harness is already running")
	}
	lastRendered := append([]byte(nil), rt.lastRendered...)
	preserveProjectConfig := rt.preserveProjectConfig
	rt.mu.Unlock()

	if err := h.prepareL2Layout(); err != nil {
		return err
	}
	doc, rendered, preserveProjectConfig, err := l2ResolveConfigDocument(h, lastRendered, preserveProjectConfig)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(h.logPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("opening harness log: %w", err)
	}
	h.mu.Lock()
	h.logFile = file
	h.killed = false
	h.killDone = nil
	h.killErr = nil
	h.mu.Unlock()

	capture := newListenerLogCapture()
	fileHandler := slog.NewJSONHandler(file, &slog.HandlerOptions{Level: slog.LevelInfo})
	logger := &l2LoggerProvider{logger: slog.New(l2LogHandler{capture: capture, file: fileHandler})}
	reg, participants, metricsEnabled, err := l2BuildRegistry(h, doc, rt, logger)
	if err != nil {
		_ = h.closeLogFile()
		return err
	}
	loadCtx, loadCancel := context.WithTimeout(context.Background(), h.opt.timeout)
	reader, err := speedconfig.Load(loadCtx, reg, []string{"--config", l2ConfigLocator(l2ConfigFilePath(h))})
	loadCancel()
	if err != nil {
		_ = h.closeLogFile()
		return fmt.Errorf("loading L2 configuration: %w", err)
	}
	reg.Supply(reader, speedconfig.ModuleName)
	if !metricsEnabled {
		recorder, metricsReader := metrics.NewNoop()
		reg.Supply(l2NoopMetrics{Recorder: recorder, Reader: metricsReader}, metrics.ModuleName)
	}

	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		done <- reg.Drive(ctx, core.Drive{
			Depth:        core.StageServe,
			Participants: participants,
			Action: func(actionCtx context.Context, _ *core.Registry) error {
				ready <- struct{}{}
				<-actionCtx.Done()
				return nil
			},
		})
	}()
	clearService := func() {
		rt.mu.Lock()
		rt.service = nil
		rt.db = nil
		rt.mu.Unlock()
	}
	fail := func(primary error) error {
		cancel()
		select {
		case driveErr := <-done:
			if driveErr != nil {
				primary = errors.Join(primary, fmt.Errorf("registry shutdown: %w", driveErr))
			}
		case <-time.After(h.opt.timeout + l2ShutdownAllowance):
			primary = errors.Join(primary, errors.New("timed out waiting for registry shutdown"))
		}
		clearService()
		_ = h.closeLogFile()
		_ = h.closeReadOnlyDB()
		return primary
	}

	timer := time.NewTimer(h.opt.timeout)
	select {
	case <-ready:
		timer.Stop()
	case driveErr := <-done:
		timer.Stop()
		cancel()
		clearService()
		_ = h.closeLogFile()
		_ = h.closeReadOnlyDB()
		if driveErr == nil {
			driveErr = errors.New("registry stopped before serving")
		}
		return fmt.Errorf("driving L2 registry: %w", driveErr)
	case <-timer.C:
		return fail(errors.New("timed out waiting for the L2 registry to serve"))
	}

	addressCtx, addressCancel := context.WithTimeout(context.Background(), h.opt.timeout)
	address, err := capture.waitAddress(addressCtx, l2ListenerName)
	addressCancel()
	if err != nil {
		return fail(fmt.Errorf("waiting for the loopback listener address: %w", err))
	}
	if err := l2WaitReady("http://"+address, h.opt.timeout); err != nil {
		return fail(err)
	}

	rt.mu.Lock()
	rt.running = true
	rt.address = address
	rt.cancel = cancel
	rt.done = done
	rt.capture = capture
	rt.lastRendered = rendered
	rt.preserveProjectConfig = preserveProjectConfig
	rt.mu.Unlock()
	h.mu.Lock()
	h.configDoc = doc
	h.mu.Unlock()
	return nil
}

func l2WaitReady(baseURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+l2HTTPServerPath, nil)
		if err == nil {
			var response *http.Response
			response, err = l2HTTPClient.Do(request)
			if err == nil {
				_, _ = io.Copy(io.Discard, response.Body)
				_ = response.Body.Close()
				if response.StatusCode == http.StatusOK {
					cancel()
					return nil
				}
				err = fmt.Errorf("GET %s answered %d", l2HTTPServerPath, response.StatusCode)
			}
		}
		cancel()
		if err != nil {
			lastErr = err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("waiting for %s at %s: %w", l2HTTPServerPath, baseURL, lastErr)
		}
		time.Sleep(l2ReadinessPoll)
	}
}

func l2StopRuntime(h *Harness, keepState bool) error {
	rt := l2RuntimeIfPresent(h)
	var errs []error
	if rt != nil {
		rt.mu.Lock()
		running := rt.running
		cancel := rt.cancel
		done := rt.done
		rt.running = false
		rt.address = ""
		rt.cancel = nil
		rt.done = nil
		rt.capture = nil
		rt.service = nil
		rt.db = nil
		rt.mu.Unlock()
		if running {
			if cancel != nil {
				cancel()
			}
			if done != nil {
				select {
				case stopErr := <-done:
					if stopErr != nil {
						errs = append(errs, stopErr)
					}
				case <-time.After(h.opt.timeout + l2ShutdownAllowance):
					errs = append(errs, errors.New("timed out waiting for the L2 registry to stop"))
				}
			}
		}
	}
	if err := h.closeReadOnlyDB(); err != nil {
		errs = append(errs, err)
	}
	if err := h.closeLogFile(); err != nil {
		errs = append(errs, err)
	}
	if !keepState {
		l2Runtimes.Delete(h)
	}
	return errors.Join(errs...)
}

func (l2Driver) stop(h *Harness) error {
	return l2StopRuntime(h, false)
}

func (l2Driver) restart(h *Harness) error {
	if err := l2StopRuntime(h, true); err != nil {
		return err
	}
	return l2Driver{}.start(h)
}

func (l2Driver) killNow(h *Harness, _ Hook, fromHandler bool) error {
	h.mu.Lock()
	if h.killed {
		done := h.killDone
		h.mu.Unlock()
		if fromHandler || done == nil {
			return nil
		}
		select {
		case <-done:
		case <-time.After(h.opt.timeout + l2ShutdownAllowance):
		}
		return nil
	}
	h.killed = true
	done := make(chan struct{})
	h.killDone = done
	h.mu.Unlock()

	finish := func() error {
		err := l2StopRuntime(h, true)
		h.mu.Lock()
		h.killErr = err
		h.mu.Unlock()
		close(done)
		return err
	}
	if fromHandler {
		go func() { _ = finish() }()
		return nil
	}
	return finish()
}

func (l2Driver) baseURL(h *Harness) (string, error) {
	rt := l2RuntimeIfPresent(h)
	if rt == nil {
		return "", errors.New("L2 harness is not running")
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if !rt.running || rt.address == "" {
		return "", errors.New("L2 harness is not running")
	}
	return "http://" + rt.address, nil
}

func (l2Driver) waitIdle(h *Harness) error {
	rt := l2RuntimeIfPresent(h)
	if rt == nil {
		return errors.New("L2 harness is not running")
	}
	rt.mu.Lock()
	running := rt.running
	service := rt.service
	rt.mu.Unlock()
	if !running || service == nil {
		return errors.New("L2 train service is not running")
	}
	ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
	defer cancel()
	return service.WaitIdle(ctx)
}
