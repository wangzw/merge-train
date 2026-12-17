package train

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/mcp/events"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/modcontract"
)

func init() { core.ProcessRegistry.Register(Module()) }

// Module returns the train module descriptor.
func Module() core.Module {
	return core.Module{
		Name: ModuleName,
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*speedlog.Logger)(nil), Optional: true},
			{Token: (*speedhttp.Router)(nil)},
			{Token: (*metrics.Recorder)(nil), Optional: true},
			{Token: (*clock.Clock)(nil), Optional: true},
			{Token: (*events.Registry)(nil), Optional: true},
		},
		Provides: []core.Provision{
			{Token: (*modcontract.TrainReady)(nil)},
		},
		Resources: []any{
			trainConfigSchema(),
			githubConfigSchema(),
			trainSpec,
			trainOperations,
			migrationsResource(),
			trainEventType,
		},
		Prepare: func(_ context.Context, reg *core.Registry) (core.Enablement, error) {
			if _, err := readConfig(reg); err != nil {
				return core.Enablement{}, err
			}
			return core.Enablement{State: core.StateEnabled}, nil
		},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			cfg, err := readConfig(reg)
			if err != nil {
				return nil, err
			}
			dbCap, err := core.Resolve[db.Database](reg)
			if err != nil {
				return nil, fmt.Errorf("train: taking up the database: %w", err)
			}
			if dbCap == nil {
				return nil, fmt.Errorf("train: database capability is nil")
			}
			repoRoot, err := os.Getwd()
			if err != nil {
				return nil, fmt.Errorf("train: resolving the repository root: %w", err)
			}
			clk, err := trainModuleClock(reg)
			if err != nil {
				return nil, err
			}
			recorder, err := trainModuleRecorder(reg)
			if err != nil {
				return nil, err
			}
			logger, err := trainModuleLogger(reg)
			if err != nil {
				return nil, err
			}
			return New(Options{
				Config:   cfg,
				RepoRoot: repoRoot,
				DB:       dbCap.DB(),
				Logger:   logger,
				Clock:    clk,
				Recorder: recorder,
			})
		},
		Init: func(_ context.Context, reg *core.Registry, instance any) error {
			svc, ok := serviceOf(instance)
			if !ok {
				return nil
			}
			router, err := core.Resolve[speedhttp.Router](reg)
			if err != nil {
				return fmt.Errorf("train: taking up the router: %w", err)
			}
			if router == nil {
				return fmt.Errorf("train: router capability is nil")
			}
			endpoint, err := router.Endpoint(trainSpec.Endpoint)
			if err != nil {
				return fmt.Errorf("train: resolving the %q endpoint: %w", trainSpec.Endpoint, err)
			}
			if endpoint == nil {
				return fmt.Errorf("train: endpoint %q is nil", trainSpec.Endpoint)
			}
			registerRoutes(endpoint, trainSpec, svc)
			registry, err := trainOptionalCapability[events.Registry](reg, "the events registry")
			if err != nil {
				return err
			}
			if trainEventRegistryMissing(registry) {
				return nil
			}
			if err := registry.Register(trainEventType.Name, &trainEventSource{svc: svc}); err != nil {
				return fmt.Errorf("train: registering the %q event source: %w", trainEventType.Name, err)
			}
			return nil
		},
		Start: func(ctx context.Context, _ *core.Registry, instance any) error {
			svc, ok := serviceOf(instance)
			if !ok {
				return nil
			}
			return svc.Start(ctx)
		},
		Stop: func(ctx context.Context, _ *core.Registry, instance any) error {
			svc, ok := serviceOf(instance)
			if !ok {
				return nil
			}
			return svc.Stop(ctx)
		},
		Close: func(context.Context, *core.Registry, any) error {
			return nil
		},
	}
}

func serviceOf(instance any) (*Service, bool) {
	svc, ok := instance.(*Service)
	return svc, ok && svc != nil
}

func trainOptionalCapability[T any](reg *core.Registry, what string) (T, error) {
	var zero T
	value, err := core.Resolve[T](reg)
	switch {
	case err == nil:
		return value, nil
	case errors.Is(err, core.ErrMissingProvider):
		return zero, nil
	default:
		return zero, fmt.Errorf("train: taking up %s: %w", what, err)
	}
}

func trainModuleClock(reg *core.Registry) (clock.Clock, error) {
	return trainOptionalCapability[clock.Clock](reg, "the clock")
}

func trainModuleRecorder(reg *core.Registry) (metrics.Recorder, error) {
	return trainOptionalCapability[metrics.Recorder](reg, "the metrics recorder")
}

func trainModuleLogger(reg *core.Registry) (*slog.Logger, error) {
	delivered, err := trainOptionalCapability[speedlog.Logger](reg, "the logging capability")
	if err != nil {
		return nil, err
	}
	if delivered != nil {
		if logger := delivered.Named(ModuleName); logger != nil {
			return logger, nil
		}
	}
	return nil, nil
}
