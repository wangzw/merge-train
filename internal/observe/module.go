package observe

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	speedconfig "github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/observability"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/modcontract"
	"github.com/wangzw/merge-train/internal/problem"
)

func init() { core.ProcessRegistry.Register(Module()) }

// Module returns the observe module descriptor.
func Module() core.Module {
	return core.Module{
		Name: ModuleName,
		Requires: []core.Requirement{
			{Token: (*speedhttp.Router)(nil)},
			{Token: (*speedhttp.Dispatcher)(nil)},
			{Token: (*speedlog.Logger)(nil), Optional: true},
			{Token: (*metrics.Recorder)(nil), Optional: true},
			{Token: (*metrics.Reader)(nil), Optional: true},
			{Token: (*observability.MeterProvider)(nil), Optional: true},
			{Token: (*clock.Clock)(nil), Optional: true},
			{Token: (*modcontract.TrainReady)(nil)},
		},
		Resources: []any{schema(), observeSpec, observeOperations},
		Prepare: func(_ context.Context, reg *core.Registry) (core.Enablement, error) {
			cfg, err := readConfig(reg)
			if err != nil {
				return core.Enablement{}, err
			}
			if err := cfg.validate(); err != nil {
				return core.Enablement{}, err
			}
			return core.Enablement{State: core.StateEnabled}, nil
		},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			product, err := newModuleProduct(reg)
			if err != nil {
				return nil, err
			}
			return product, nil
		},
		Init: func(_ context.Context, reg *core.Registry, instance any) error {
			p, ok := moduleProductOf(instance)
			if !ok {
				return nil
			}
			return p.init(reg)
		},
		Stop: func(_ context.Context, _ *core.Registry, instance any) error {
			p, ok := moduleProductOf(instance)
			if !ok || p.metrics == nil {
				return nil
			}
			return p.metrics.unregisterOTel()
		},
		Close: func(context.Context, *core.Registry, any) error {
			return nil
		},
	}
}

type moduleProduct struct {
	cfg           Config
	router        speedhttp.Router
	dispatcher    speedhttp.Dispatcher
	logger        *slog.Logger
	clk           clock.Clock
	recorder      metrics.Recorder
	reader        metrics.Reader
	meterProvider observability.MeterProvider
	client        *dispatcherClient
	counters      *observeCounters
	views         *viewsService
	changes       *changesService
	report        *reportService
	metrics       *metricsService
	mcpTrainPath  string
}

func moduleProductOf(instance any) (*moduleProduct, bool) {
	p, ok := instance.(*moduleProduct)
	return p, ok && p != nil
}

func newModuleProduct(reg *core.Registry) (*moduleProduct, error) {
	cfg, err := readConfig(reg)
	if err != nil {
		return nil, err
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	router, err := core.Resolve[speedhttp.Router](reg)
	if err != nil {
		return nil, fmt.Errorf("%s: taking up the HTTP router: %w", ModuleName, err)
	}
	if endpoint, err := router.Endpoint(cfg.TrainEndpoint); err != nil || endpoint == nil {
		return nil, &problem.ConfigError{
			Key:    trainEndpointKey,
			Value:  cfg.TrainEndpoint,
			Detail: "must name a declared endpoint",
		}
	}
	dispatcher, err := core.Resolve[speedhttp.Dispatcher](reg)
	if err != nil {
		return nil, fmt.Errorf("%s: taking up the HTTP dispatcher: %w", ModuleName, err)
	}

	logger, err := resolveModuleLogger(reg)
	if err != nil {
		return nil, err
	}
	recorder, reader, err := resolveMetricsCapabilities(reg)
	if err != nil {
		return nil, err
	}
	meterProvider, err := resolveOptionalCapability[observability.MeterProvider](reg, "the meter provider")
	if err != nil {
		return nil, err
	}
	clk, err := resolveModuleClock(reg)
	if err != nil {
		return nil, err
	}

	client := newDispatcherClient(dispatcher, cfg.TrainEndpoint)
	counters := newObserveCounters()
	now := clk.Now
	return &moduleProduct{
		cfg:           cfg,
		router:        router,
		dispatcher:    dispatcher,
		logger:        logger,
		clk:           clk,
		recorder:      recorder,
		reader:        reader,
		meterProvider: meterProvider,
		client:        client,
		counters:      counters,
		views:         newViewsService(client, logger, now),
		changes:       newChangesService(client, logger, counters, cfg.PageSize, now),
		report:        newReportService(client, logger, now, cfg.ReportWindow, cfg.TrainEndpoint),
		metrics: newMetricsService(
			cfg, client, logger, recorder, reader, counters, meterProvider, projectTrainView, now,
		),
		mcpTrainPath: readMCPTrainPath(reg),
	}, nil
}

type mcpModuleConfig struct {
	Servers map[string]mcpServerConfig `config:"servers"`
}

type mcpServerConfig struct {
	Endpoint string `config:"endpoint"`
	Path     string `config:"path"`
}

func readMCPTrainPath(reg *core.Registry) string {
	reader, err := core.Resolve[speedconfig.Reader](reg)
	if err != nil {
		return ""
	}
	var cfg mcpModuleConfig
	if err := reader.Decode("mcp", &cfg); err != nil {
		return ""
	}
	return cfg.Servers["train"].Path
}

func resolveOptionalCapability[T any](reg *core.Registry, what string) (T, error) {
	var zero T
	value, err := core.Resolve[T](reg)
	switch {
	case err == nil:
		return value, nil
	case errors.Is(err, core.ErrMissingProvider):
		return zero, nil
	default:
		return zero, fmt.Errorf("%s: taking up %s: %w", ModuleName, what, err)
	}
}

func resolveModuleLogger(reg *core.Registry) (*slog.Logger, error) {
	delivered, err := resolveOptionalCapability[speedlog.Logger](reg, "the logging capability")
	if err != nil {
		return nil, err
	}
	if delivered != nil {
		if logger := delivered.Named(ModuleName); logger != nil {
			return logger, nil
		}
	}
	return speedlog.Default().With(speedlog.ModuleAttrKey, ModuleName), nil
}

func resolveMetricsCapabilities(reg *core.Registry) (metrics.Recorder, metrics.Reader, error) {
	recorder, err := resolveOptionalCapability[metrics.Recorder](reg, "the metrics recorder")
	if err != nil {
		return nil, nil, err
	}
	reader, err := resolveOptionalCapability[metrics.Reader](reg, "the metrics reader")
	if err != nil {
		return nil, nil, err
	}
	if recorder == nil || reader == nil {
		noopRecorder, noopReader := metrics.NewNoop()
		if recorder == nil {
			recorder = noopRecorder
		}
		if reader == nil {
			reader = noopReader
		}
	}
	return recorder, reader, nil
}

func resolveModuleClock(reg *core.Registry) (clock.Clock, error) {
	clk, err := resolveOptionalCapability[clock.Clock](reg, "the clock")
	if err != nil {
		return nil, err
	}
	if clk == nil {
		clk = clock.Real()
	}
	return clk, nil
}

func (p *moduleProduct) init(reg *core.Registry) error {
	if p.router == nil {
		return fmt.Errorf("%s: HTTP router is unavailable", ModuleName)
	}
	operations := buildOperationMap(
		core.Resources[speedhttp.Operations](reg),
		core.Resources[speedhttp.Spec](reg),
	)
	apiEndpoint := observeSpec.Endpoint
	if apiEndpoint == "" {
		apiEndpoint = observeEndpoint
	}
	endpoint, err := p.router.Endpoint(apiEndpoint)
	if err != nil {
		return fmt.Errorf("%s: registering routes on endpoint %q: %w", ModuleName, apiEndpoint, err)
	}
	if endpoint == nil {
		return fmt.Errorf("%s: endpoint %q is unavailable", ModuleName, apiEndpoint)
	}
	endpoint.Route(
		trainsOperation.Method,
		observeSpec.ResolvePath(trainsOperation.Path),
		trainsOperation.Handle(p.views.handleTrains),
	)
	endpoint.Route(
		trainOperation.Method,
		observeSpec.ResolvePath(trainOperation.Path),
		trainOperation.Handle(p.views.handleTrain),
	)
	endpoint.Route(
		changesOperation.Method,
		observeSpec.ResolvePath(changesOperation.Path),
		changesOperation.Handle(p.changes.handleChanges),
	)
	endpoint.Route(
		reportOperation.Method,
		observeSpec.ResolvePath(reportOperation.Path),
		reportOperation.Handle(p.report.handleReport),
	)
	if p.cfg.Metrics {
		endpoint.Route(
			metricsOperation.Method,
			observeSpec.ResolvePath(metricsOperation.Path),
			metricsOperation.Handle(p.metrics.handleMetrics),
		)
	}

	var skipPath func(string) bool
	if p.mcpTrainPath != "" {
		mcpPath := p.mcpTrainPath
		skipPath = func(path string) bool { return path == mcpPath }
	}
	middleware := newObserveMiddleware(middlewareOptions{
		Operations: operations,
		Recorder:   p.recorder,
		Clock:      p.clk,
		OnRequest:  p.counters.addRequest,
		SkipPath:   skipPath,
	})
	for _, name := range observeMiddlewareEndpoints(p.cfg.TrainEndpoint, apiEndpoint) {
		target, err := p.router.Endpoint(name)
		if err != nil {
			return fmt.Errorf("%s: registering middleware on endpoint %q: %w", ModuleName, name, err)
		}
		if target == nil {
			return fmt.Errorf("%s: endpoint %q is unavailable", ModuleName, name)
		}
		target.Use(middleware)
	}

	if p.cfg.Metrics && p.meterProvider != nil && p.metrics != nil {
		if err := p.metrics.registerOTel(); err != nil {
			return err
		}
	}
	return nil
}

func observeMiddlewareEndpoints(trainEndpoint, apiEndpoint string) []string {
	names := make([]string, 0, 2)
	seen := make(map[string]struct{}, 2)
	for _, name := range []string{trainEndpoint, apiEndpoint} {
		if name == "" {
			continue
		}
		if _, duplicate := seen[name]; duplicate {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	return names
}
