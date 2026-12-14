package metrics

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/observability"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

func resolveCapabilities(reg *core.Registry) (Recorder, Reader, error) {
	recAny, err := reg.Resolve((*Recorder)(nil))
	if err != nil {
		return nil, nil, fmt.Errorf("resolve Recorder: %w", err)
	}
	rec, ok := recAny.(Recorder)
	if !ok {
		return nil, nil, fmt.Errorf("resolved Recorder has type %T", recAny)
	}
	rdAny, err := reg.Resolve((*Reader)(nil))
	if err != nil {
		return nil, nil, fmt.Errorf("resolve Reader: %w", err)
	}
	rd, ok := rdAny.(Reader)
	if !ok {
		return nil, nil, fmt.Errorf("resolved Reader has type %T", rdAny)
	}
	return rec, rd, nil
}

// TestModuleDescriptor checks the module name, non-exclusive provided tokens, and optional provider requirement.
func TestModuleDescriptor(t *testing.T) {
	if ModuleName != "metrics" {
		t.Fatalf("ModuleName = %q, want %q", ModuleName, "metrics")
	}
	m := Module()
	if m.Name != ModuleName {
		t.Errorf("module name = %q, want %q", m.Name, ModuleName)
	}
	if m.New == nil {
		t.Error("module has no New callback")
	}
	if len(m.Provides) != 2 {
		t.Fatalf("Provides has %d entries, want 2", len(m.Provides))
	}
	var hasRecorder, hasReader bool
	for _, p := range m.Provides {
		if p.Exclusive {
			t.Errorf("token %T is exclusive, want non-exclusive", p.Token)
		}
		switch p.Token {
		case (*Recorder)(nil):
			hasRecorder = true
		case (*Reader)(nil):
			hasReader = true
		default:
			t.Errorf("unexpected provided token %T", p.Token)
		}
	}
	if !hasRecorder || !hasReader {
		t.Errorf("Provides recorder=%v reader=%v, want both", hasRecorder, hasReader)
	}
	if len(m.Requires) != 1 {
		t.Fatalf("Requires has %d entries, want 1", len(m.Requires))
	}
	req := m.Requires[0]
	if req.Token != (*observability.MeterProvider)(nil) {
		t.Errorf("Requires token = %T, want *observability.MeterProvider", req.Token)
	}
	if !req.Optional {
		t.Error("MeterProvider requirement is not optional")
	}
}

// TestModuleRunsWithoutMeterProvider checks New succeeds without a provider and shares one backend across both interfaces.
func TestModuleRunsWithoutMeterProvider(t *testing.T) {
	reg := core.New()
	reg.Register(Module())
	labels := Labels{"target": "main"}
	err := reg.Drive(context.Background(), core.Drive{
		Depth:        core.StageNew,
		Participants: []string{ModuleName},
		Action: func(_ context.Context, reg *core.Registry) error {
			rec, rd, err := resolveCapabilities(reg)
			if err != nil {
				return err
			}
			rec.RecordHistogram("merge_train_tick_duration_seconds", labels, 0.5)
			got := rd.Histograms()
			if len(got) != 1 {
				return fmt.Errorf("got %d histograms, want 1", len(got))
			}
			if got[0].Name != "merge_train_tick_duration_seconds" || got[0].Count != 1 || got[0].Sum != 0.5 {
				return fmt.Errorf("unexpected histogram %+v", got[0])
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Drive: %v", err)
	}
}

// TestModuleConstructsMeterProviderFirst checks an optional provider module constructs before metrics and receives samples.
func TestModuleConstructsMeterProviderFirst(t *testing.T) {
	const providerName = "z-meter-provider"
	if providerName <= ModuleName {
		t.Fatalf("test provider name %q must sort after %q", providerName, ModuleName)
	}
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := mp.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown meter provider: %v", err)
		}
	})
	reg := core.New()
	var order []string
	reg.Register(core.Module{
		Name:     providerName,
		Provides: []core.Provision{{Token: (*observability.MeterProvider)(nil)}},
		New: func(_ context.Context, _ *core.Registry) (any, error) {
			order = append(order, providerName)
			return mp, nil
		},
	})
	mod := Module()
	innerNew := mod.New
	mod.New = func(ctx context.Context, reg *core.Registry) (any, error) {
		order = append(order, ModuleName)
		return innerNew(ctx, reg)
	}
	reg.Register(mod)
	labels := Labels{"target": "main"}
	err := reg.Drive(context.Background(), core.Drive{
		Depth:        core.StageNew,
		Participants: []string{ModuleName, providerName},
		Action: func(_ context.Context, reg *core.Registry) error {
			rec, rd, err := resolveCapabilities(reg)
			if err != nil {
				return err
			}
			rec.RecordHistogram("merge_train_tick_duration_seconds", labels, 0.5)
			if got := rd.Histograms(); len(got) != 1 || got[0].Count != 1 {
				return fmt.Errorf("in-process histograms = %+v, want one sample", got)
			}
			rm := collectResourceMetrics(t, reader)
			hist, ok := findOTelHistogram(t, rm, "merge_train_tick_duration_seconds")
			if !ok {
				return fmt.Errorf("provider did not receive tick histogram")
			}
			if len(hist.DataPoints) != 1 || hist.DataPoints[0].Count != 1 {
				return fmt.Errorf("provider histogram points = %+v, want one with count 1", hist.DataPoints)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Drive: %v", err)
	}
	wantOrder := []string{providerName, ModuleName}
	if !slices.Equal(order, wantOrder) {
		t.Errorf("construction order = %v, want %v", order, wantOrder)
	}
}

// TestModuleSuppliedNoop checks supplying the first NewNoop result satisfies both capabilities and discards samples.
func TestModuleSuppliedNoop(t *testing.T) {
	reg := core.New()
	reg.Register(Module())
	noopRec, noopReader := NewNoop()
	reg.Supply(noopRec, ModuleName)
	err := reg.Drive(context.Background(), core.Drive{
		Depth:        core.StageNew,
		Participants: []string{ModuleName},
		Action: func(_ context.Context, reg *core.Registry) error {
			rec, rd, err := resolveCapabilities(reg)
			if err != nil {
				return err
			}
			if rec != noopRec {
				return fmt.Errorf("resolved Recorder is not the supplied noop instance")
			}
			if rd != noopReader {
				return fmt.Errorf("resolved Reader is not the supplied noop instance")
			}
			rec.RecordHistogram("merge_train_tick_duration_seconds", Labels{"target": "main"}, 0.5)
			if got := rd.Histograms(); len(got) != 0 {
				return fmt.Errorf("noop reader returned %d histograms, want 0", len(got))
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Drive: %v", err)
	}
}

// TestModuleTreatsMeterProviderResolutionFailureAsNil checks ambiguous provider resolution falls back to in-process recording.
func TestModuleTreatsMeterProviderResolutionFailureAsNil(t *testing.T) {
	readers := make([]*sdkmetric.ManualReader, 2)
	providers := make([]*sdkmetric.MeterProvider, 2)
	for i := range providers {
		readers[i] = sdkmetric.NewManualReader()
		providers[i] = sdkmetric.NewMeterProvider(sdkmetric.WithReader(readers[i]))
	}
	t.Cleanup(func() {
		for i, mp := range providers {
			if err := mp.Shutdown(context.Background()); err != nil {
				t.Errorf("shutdown meter provider %d: %v", i, err)
			}
		}
	})
	reg := core.New()
	names := []string{"a-meter-provider", "b-meter-provider"}
	for i, name := range names {
		mp := providers[i]
		reg.Register(core.Module{
			Name:     name,
			Provides: []core.Provision{{Token: (*observability.MeterProvider)(nil)}},
			New: func(_ context.Context, _ *core.Registry) (any, error) {
				return mp, nil
			},
		})
	}
	reg.Register(Module())
	err := reg.Drive(context.Background(), core.Drive{
		Depth:        core.StageNew,
		Participants: []string{ModuleName, names[0], names[1]},
		Action: func(_ context.Context, reg *core.Registry) error {
			rec, rd, err := resolveCapabilities(reg)
			if err != nil {
				return err
			}
			rec.RecordHistogram("merge_train_tick_duration_seconds", Labels{"target": "main"}, 0.5)
			if got := rd.Histograms(); len(got) != 1 || got[0].Count != 1 {
				return fmt.Errorf("in-process histograms = %+v, want one sample", got)
			}
			for i, reader := range readers {
				rm := collectResourceMetrics(t, reader)
				if metricCount(rm) != 0 {
					return fmt.Errorf("provider %d received %d metrics despite resolution failure", i, metricCount(rm))
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Drive: %v", err)
	}
}

// TestModuleInitRegistersProcessRegistry checks the package init registered the module descriptor in ProcessRegistry.
func TestModuleInitRegistersProcessRegistry(t *testing.T) {
	m, ok := core.ProcessRegistry.Lookup(ModuleName)
	if !ok {
		t.Fatalf("ProcessRegistry lacks module %q", ModuleName)
	}
	if m.Name != ModuleName {
		t.Errorf("registered name = %q, want %q", m.Name, ModuleName)
	}
	if len(m.Provides) != 2 {
		t.Errorf("registered module provides %d capabilities, want 2", len(m.Provides))
	}
}
